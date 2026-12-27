# SQLite Double-Entry Ledger in Go

Here is a Go implementation using SQLite (`database/sql` + `github.com/mattn/go-sqlite3`) and `github.com/shopspring/decimal` that matches your schema and types, with a couple of practical adjustments noted below.

## Schema & Model Notes

* **`transaction_line` needs an amount:** Your `CREATE TABLE` and `TransactionLine` struct didn't include an amount column, which double-entry / reversal ledgers need. Below adds `amount TEXT NOT NULL` (or `NUMERIC`) to `transaction_line` and `Amount decimal.Decimal` to `TransactionLine` so exact decimal precision is preserved without floating-point rounding.

* **Trackable account modifications:** Adds an append-only `account_history` audit table that records `CREATE` and `UPDATE` events (previous/new name, previous/new `parent_id`, `changed_by`, `reason`, and `datetime_ms`) inside the same SQL transaction as every account change.

* **Foreign keys & UUIDs:** Enables `PRAGMA foreign_keys = ON;` on open so `ON DELETE CASCADE` works, and stores UUIDs as 16-byte `BLOB`s (`uuid.UUID[:]`).

* **`TransactionLine` embedding:** Embedding `Transaction` and `Account` inside `TransactionLine` can cause field/method collisions in Go; the implementation below keeps your struct names while populating `TransactionID` / `AccountID` explicitly.

## Implementation

```go
package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	_ "github.com/mattn/go-sqlite3"
	"github.com/shopspring/decimal"
)

const schemaSQL = `
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS transaction (
	id BLOB PRIMARY KEY,
	ref TEXT NOT NULL,
	description TEXT,
	datetime_ms INTEGER NOT NULL,
	year INTEGER NOT NULL,
	month INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS account (
	id BLOB PRIMARY KEY,
	name TEXT UNIQUE,
	parent_id BLOB,
	datetime_ms INTEGER NOT NULL,
	updated_ms INTEGER NOT NULL,
	FOREIGN KEY (parent_id) REFERENCES account(id)
);

CREATE TABLE IF NOT EXISTS account_history (
	id BLOB PRIMARY KEY,
	account_id BLOB NOT NULL,
	action TEXT NOT NULL,
	old_name TEXT,
	new_name TEXT,
	old_parent_id BLOB,
	new_parent_id BLOB,
	changed_by TEXT,
	reason TEXT,
	datetime_ms INTEGER NOT NULL,
	FOREIGN KEY (account_id) REFERENCES account(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS transaction_line (
	id BLOB PRIMARY KEY,
	transaction_id BLOB NOT NULL,
	account_id BLOB NOT NULL,
	amount TEXT NOT NULL,
	note TEXT,
	FOREIGN KEY (transaction_id) REFERENCES transaction(id) ON DELETE CASCADE,
	FOREIGN KEY (account_id) REFERENCES account(id)
);

CREATE INDEX IF NOT EXISTS idx_transaction_year_month ON transaction(year, month);
CREATE INDEX IF NOT EXISTS idx_line_transaction_id ON transaction_line(transaction_id);
CREATE INDEX IF NOT EXISTS idx_line_account_id ON transaction_line(account_id);
CREATE INDEX IF NOT EXISTS idx_account_history_account_id ON account_history(account_id, datetime_ms);
`

type Transaction struct {
	ID          uuid.UUID
	Ref         string
	Time        time.Time
	Description string
	Lines       []TransactionLine
}

type Account struct {
	Parent    *Account
	ID        uuid.UUID
	Name      string
	Time      time.Time
	UpdatedAt time.Time
}

type AccountHistory struct {
	ID          uuid.UUID
	AccountID   uuid.UUID
	Action      string // "CREATE" or "UPDATE"
	OldName     *string
	NewName     *string
	OldParentID *uuid.UUID
	NewParentID *uuid.UUID
	ChangedBy   string
	Reason      string
	Time        time.Time
}

type TransactionLine struct {
	Transaction
	Account
	ID            uuid.UUID
	TransactionID uuid.UUID
	AccountID     uuid.UUID
	Amount        decimal.Decimal
	Note          string
}

type Store struct {
	db *sql.DB
}

var initialAccounts = []string{"asset", "equity", "liability", "income", "expense"}

// OpenOrCreate opens (or creates) the SQLite database at dbPath, initializes
// the schema, and seeds the default root accounts idempotently.
func OpenOrCreate(ctx context.Context, dbPath string) (*Store, error) {
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite db: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite db: %w", err)
	}

	if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init schema: %w", err)
	}

	s := &Store{db: db}
	now := time.Now().UTC()
	for _, name := range initialAccounts {
		if _, err := s.ensureRootAccount(ctx, name, now); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("seed account %q: %w", name, err)
		}
	}
	return s, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) ensureRootAccount(ctx context.Context, name string, ts time.Time) (Account, error) {
	existing, err := s.GetAccount(ctx, name)
	if err == nil {
		return existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Account{}, err
	}
	return s.AddAccount(ctx, Account{
		ID:   uuid.New(),
		Name: name,
		Time: ts,
	})
}

// AddAccount inserts an account and records a CREATE entry in account_history atomically.
func (s *Store) AddAccount(ctx context.Context, acc Account) (Account, error) {
	if acc.ID == uuid.Nil {
		acc.ID = uuid.New()
	}
	if acc.Time.IsZero() {
		acc.Time = time.Now().UTC()
	} else {
		acc.Time = acc.Time.UTC()
	}
	acc.UpdatedAt = acc.Time

	var parentBlob any
	if acc.Parent != nil {
		if acc.Parent.ID == uuid.Nil {
			return Account{}, errors.New("parent account ID is required")
		}
		parentBlob = acc.Parent.ID[:]
	}

	txDB, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Account{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = txDB.Rollback() }()

	_, err = txDB.ExecContext(
		ctx,
		`INSERT INTO account (id, name, parent_id, datetime_ms, updated_ms) VALUES (?, ?, ?, ?, ?)`,
		acc.ID[:], acc.Name, parentBlob, acc.Time.UnixMilli(), acc.UpdatedAt.UnixMilli(),
	)
	if err != nil {
		return Account{}, fmt.Errorf("insert account: %w", err)
	}

	histID := uuid.New()
	_, err = txDB.ExecContext(
		ctx,
		`INSERT INTO account_history
			(id, account_id, action, old_name, new_name, old_parent_id, new_parent_id, changed_by, reason, datetime_ms)
		 VALUES (?, ?, 'CREATE', NULL, ?, NULL, ?, 'system', 'initial creation', ?)`,
		histID[:], acc.ID[:], acc.Name, parentBlob, acc.Time.UnixMilli(),
	)
	if err != nil {
		return Account{}, fmt.Errorf("insert account history: %w", err)
	}

	if err := txDB.Commit(); err != nil {
		return Account{}, fmt.Errorf("commit tx: %w", err)
	}
	return acc, nil
}

// UpdateAccount updates an account's name and/or parent and appends an UPDATE audit entry.
func (s *Store) UpdateAccount(ctx context.Context, id uuid.UUID, newName string, newParentID *uuid.UUID, changedBy, reason string) (Account, error) {
	if id == uuid.Nil {
		return Account{}, errors.New("account ID is required")
	}
	now := time.Now().UTC()

	txDB, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Account{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = txDB.Rollback() }()

	var oldName sql.NullString
	var oldParentBytes []byte
	var createdMS int64
	err = txDB.QueryRowContext(
		ctx,
		`SELECT name, parent_id, datetime_ms FROM account WHERE id = ?`,
		id[:],
	).Scan(&oldName, &oldParentBytes, &createdMS)
	if err != nil {
		return Account{}, fmt.Errorf("load account for update: %w", err)
	}

	var oldParentBlob any
	if len(oldParentBytes) > 0 {
		oldParentBlob = oldParentBytes
	}
	var newParentBlob any
	if newParentID != nil && *newParentID != uuid.Nil {
		newParentBlob = (*newParentID)[:]
	}

	_, err = txDB.ExecContext(
		ctx,
		`UPDATE account SET name = ?, parent_id = ?, updated_ms = ? WHERE id = ?`,
		newName, newParentBlob, now.UnixMilli(), id[:],
	)
	if err != nil {
		return Account{}, fmt.Errorf("update account: %w", err)
	}

	histID := uuid.New()
	_, err = txDB.ExecContext(
		ctx,
		`INSERT INTO account_history
			(id, account_id, action, old_name, new_name, old_parent_id, new_parent_id, changed_by, reason, datetime_ms)
		 VALUES (?, ?, 'UPDATE', ?, ?, ?, ?, ?, ?, ?)`,
		histID[:], id[:], oldName.String, newName, oldParentBlob, newParentBlob, changedBy, reason, now.UnixMilli(),
	)
	if err != nil {
		return Account{}, fmt.Errorf("insert account history: %w", err)
	}

	if err := txDB.Commit(); err != nil {
		return Account{}, fmt.Errorf("commit tx: %w", err)
	}

	return s.getAccountByID(ctx, id)
}

// GetAccountHistory returns the chronological audit trail for an account.
func (s *Store) GetAccountHistory(ctx context.Context, accountID uuid.UUID) ([]AccountHistory, error) {
	rows, err := s.db.QueryContext(
		ctx,
		`SELECT id, account_id, action, old_name, new_name, old_parent_id, new_parent_id, changed_by, reason, datetime_ms
		 FROM account_history
		 WHERE account_id = ?
		 ORDER BY datetime_ms ASC, id ASC`,
		accountID[:],
	)
	if err != nil {
		return nil, fmt.Errorf("query account history: %w", err)
	}
	defer rows.Close()

	var history []AccountHistory
	for rows.Next() {
		var idBytes, accBytes, oldPBytes, newPBytes []byte
		var action string
		var oldName, newName, changedBy, reason sql.NullString
		var ms int64

		if err := rows.Scan(
			&idBytes, &accBytes, &action,
			&oldName, &newName, &oldPBytes, &newPBytes,
			&changedBy, &reason, &ms,
		); err != nil {
			return nil, fmt.Errorf("scan account history row: %w", err)
		}

		hID, _ := uuid.FromBytes(idBytes)
		aID, _ := uuid.FromBytes(accBytes)
		entry := AccountHistory{
			ID:        hID,
			AccountID: aID,
			Action:    action,
			ChangedBy: changedBy.String,
			Reason:    reason.String,
			Time:      time.UnixMilli(ms).UTC(),
		}
		if oldName.Valid {
			v := oldName.String
			entry.OldName = &v
		}
		if newName.Valid {
			v := newName.String
			entry.NewName = &v
		}
		if len(oldPBytes) > 0 {
			pid, _ := uuid.FromBytes(oldPBytes)
			entry.OldParentID = &pid
		}
		if len(newPBytes) > 0 {
			pid, _ := uuid.FromBytes(newPBytes)
			entry.NewParentID = &pid
		}
		history = append(history, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate account history: %w", err)
	}
	return history, nil
}

// GetAccount fetches an account by name and resolves its parent chain.
func (s *Store) GetAccount(ctx context.Context, name string) (Account, error) {
	row := s.db.QueryRowContext(
		ctx,
		`SELECT id, name, parent_id, datetime_ms, updated_ms FROM account WHERE name = ?`,
		name,
	)
	return s.scanAccountWithParent(ctx, row)
}

func (s *Store) getAccountByID(ctx context.Context, id uuid.UUID) (Account, error) {
	row := s.db.QueryRowContext(
		ctx,
		`SELECT id, name, parent_id, datetime_ms, updated_ms FROM account WHERE id = ?`,
		id[:],
	)
	return s.scanAccountWithParent(ctx, row)
}

func (s *Store) scanAccountWithParent(ctx context.Context, row *sql.Row) (Account, error) {
	var idBytes []byte
	var name sql.NullString
	var parentBytes []byte
	var createdMS, updatedMS int64

	if err := row.Scan(&idBytes, &name, &parentBytes, &createdMS, &updatedMS); err != nil {
		return Account{}, err
	}

	id, err := uuid.FromBytes(idBytes)
	if err != nil {
		return Account{}, fmt.Errorf("parse account id: %w", err)
	}

	acc := Account{
		ID:        id,
		Name:      name.String,
		Time:      time.UnixMilli(createdMS).UTC(),
		UpdatedAt: time.UnixMilli(updatedMS).UTC(),
	}

	if len(parentBytes) > 0 {
		pid, err := uuid.FromBytes(parentBytes)
		if err != nil {
			return Account{}, fmt.Errorf("parse parent id: %w", err)
		}
		parent, err := s.getAccountByID(ctx, pid)
		if err != nil {
			return Account{}, fmt.Errorf("load parent account: %w", err)
		}
		acc.Parent = &parent
	}
	return acc, nil
}

// AddTransactions groups lines by TransactionID (creating a new UUID if missing),
// verifies double-entry balance (sum of Amount == 0 per transaction), and
// writes all transactions + lines atomically.
func (s *Store) AddTransactions(ctx context.Context, lines []TransactionLine) ([]Transaction, error) {
	if len(lines) == 0 {
		return nil, errors.New("transactionlines cannot be empty")
	}

	grouped := make(map[uuid.UUID][]TransactionLine)
	order := make([]uuid.UUID, 0)

	for _, l := range lines {
		txID := l.TransactionID
		if txID == uuid.Nil {
			txID = l.Transaction.ID
		}
		if txID == uuid.Nil {
			txID = uuid.New()
		}
		if _, exists := grouped[txID]; !exists {
			order = append(order, txID)
		}
		l.TransactionID = txID
		if l.AccountID == uuid.Nil && l.Account.ID != uuid.Nil {
			l.AccountID = l.Account.ID
		}
		if l.ID == uuid.Nil {
			l.ID = uuid.New()
		}
		grouped[txID] = append(grouped[txID], l)
	}

	txDB, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = txDB.Rollback() }()

	result := make([]Transaction, 0, len(order))

	for _, txID := range order {
		txLines := grouped[txID]
		sum := decimal.Zero
		for _, l := range txLines {
			sum = sum.Add(l.Amount)
		}
		if !sum.IsZero() {
			return nil, fmt.Errorf("transaction %s is unbalanced: sum=%s", txID, sum.String())
		}

		head := txLines[0].Transaction
		ts := head.Time
		if ts.IsZero() {
			ts = time.Now().UTC()
		} else {
			ts = ts.UTC()
		}

		_, err := txDB.ExecContext(
			ctx,
			`INSERT INTO transaction (id, ref, description, datetime_ms, year, month)
			 VALUES (?, ?, ?, ?, ?, ?)`,
			txID[:], head.Ref, head.Description, ts.UnixMilli(), ts.Year(), int(ts.Month()),
		)
		if err != nil {
			return nil, fmt.Errorf("insert transaction %s: %w", txID, err)
		}

		persistedLines := make([]TransactionLine, 0, len(txLines))
		for _, l := range txLines {
			_, err := txDB.ExecContext(
				ctx,
				`INSERT INTO transaction_line (id, transaction_id, account_id, amount, note)
				 VALUES (?, ?, ?, ?, ?)`,
				l.ID[:], txID[:], l.AccountID[:], l.Amount.String(), l.Note,
			)
			if err != nil {
				return nil, fmt.Errorf("insert line %s: %w", l.ID, err)
			}
			l.Transaction = Transaction{
				ID:          txID,
				Ref:         head.Ref,
				Time:        ts,
				Description: head.Description,
			}
			persistedLines = append(persistedLines, l)
		}

		result = append(result, Transaction{
			ID:          txID,
			Ref:         head.Ref,
			Time:        ts,
			Description: head.Description,
			Lines:       persistedLines,
		})
	}

	if err := txDB.Commit(); err != nil {
		return nil, fmt.Errorf("commit tx: %w", err)
	}
	return result, nil
}

// GetTransactions returns transactions matching optional filters (year > 0, month > 0, accountID != Nil).
func (s *Store) GetTransactions(ctx context.Context, year, month int, accountID uuid.UUID) ([]Transaction, error) {
	query := `
		SELECT DISTINCT
			t.id, t.ref, t.description, t.datetime_ms,
			l.id, l.transaction_id, l.account_id, l.amount, l.note,
			a.id, a.name, a.parent_id, a.datetime_ms, a.updated_ms
		FROM transaction t
		JOIN transaction_line l ON l.transaction_id = t.id
		JOIN account a ON a.id = l.account_id
		WHERE 1=1
	`
	args := make([]any, 0, 3)

	if year > 0 {
		query += ` AND t.year = ?`
		args = append(args, year)
	}
	if month > 0 {
		query += ` AND t.month = ?`
		args = append(args, month)
	}
	if accountID != uuid.Nil {
		query += ` AND EXISTS (
			SELECT 1 FROM transaction_line l2
			WHERE l2.transaction_id = t.id AND l2.account_id = ?
		)`
		args = append(args, accountID[:])
	}
	query += ` ORDER BY t.datetime_ms ASC, t.id ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query transactions: %w", err)
	}
	defer rows.Close()

	txMap := make(map[uuid.UUID]*Transaction)
	txOrder := make([]uuid.UUID, 0)
	parentIDs := make(map[uuid.UUID]uuid.UUID)

	for rows.Next() {
		var tIDBytes, lIDBytes, lTxIDBytes, lAccIDBytes, aIDBytes, aParentBytes []byte
		var ref, desc, note, amountStr sql.NullString
		var tMS, aMS, aUpdatedMS int64
		var accName sql.NullString

		if err := rows.Scan(
			&tIDBytes, &ref, &desc, &tMS,
			&lIDBytes, &lTxIDBytes, &lAccIDBytes, &amountStr, &note,
			&aIDBytes, &accName, &aParentBytes, &aMS, &aUpdatedMS,
		); err != nil {
			return nil, fmt.Errorf("scan transaction row: %w", err)
		}

		amount, err := decimal.NewFromString(amountStr.String)
		if err != nil {
			return nil, fmt.Errorf("parse amount %q: %w", amountStr.String, err)
		}

		tID, _ := uuid.FromBytes(tIDBytes)
		lID, _ := uuid.FromBytes(lIDBytes)
		lTxID, _ := uuid.FromBytes(lTxIDBytes)
		lAccID, _ := uuid.FromBytes(lAccIDBytes)
		aID, _ := uuid.FromBytes(aIDBytes)

		tx, ok := txMap[tID]
		if !ok {
			tx = &Transaction{
				ID:          tID,
				Ref:         ref.String,
				Description: desc.String,
				Time:        time.UnixMilli(tMS).UTC(),
			}
			txMap[tID] = tx
			txOrder = append(txOrder, tID)
		}

		acc := Account{
			ID:        aID,
			Name:      accName.String,
			Time:      time.UnixMilli(aMS).UTC(),
			UpdatedAt: time.UnixMilli(aUpdatedMS).UTC(),
		}
		if len(aParentBytes) > 0 {
			pid, _ := uuid.FromBytes(aParentBytes)
			parentIDs[aID] = pid
		}

		line := TransactionLine{
			ID:            lID,
			TransactionID: lTxID,
			AccountID:     lAccID,
			Amount:        amount,
			Note:          note.String,
			Transaction:   *tx,
			Account:       acc,
		}
		tx.Lines = append(tx.Lines, line)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate transaction rows: %w", err)
	}

	out := make([]Transaction, 0, len(txOrder))
	for _, id := range txOrder {
		out = append(out, *txMap[id])
	}
	return out, nil
}

// Reversal creates a compensating transaction that negates every line of txID.
func (s *Store) Reversal(ctx context.Context, txID uuid.UUID, reason string, at time.Time) (Transaction, error) {
	if at.IsZero() {
		at = time.Now().UTC()
	}

	txRows, err := s.db.QueryContext(
		ctx,
		`SELECT t.ref, t.description, l.account_id, l.amount, l.note
		 FROM transaction t
		 JOIN transaction_line l ON l.transaction_id = t.id
		 WHERE t.id = ?`,
		txID[:],
	)
	if err != nil {
		return Transaction{}, fmt.Errorf("load tx for reversal: %w", err)
	}
	defer txRows.Close()

	var origRef, origDesc string
	var revLines []TransactionLine
	revID := uuid.New()

	for txRows.Next() {
		var ref, desc, note, amountStr sql.NullString
		var accBytes []byte
		if err := txRows.Scan(&ref, &desc, &accBytes, &amountStr, &note); err != nil {
			return Transaction{}, fmt.Errorf("scan reversal line: %w", err)
		}
		amount, err := decimal.NewFromString(amountStr.String)
		if err != nil {
			return Transaction{}, fmt.Errorf("parse amount %q: %w", amountStr.String, err)
		}
		origRef = ref.String
		origDesc = desc.String
		accID, err := uuid.FromBytes(accBytes)
		if err != nil {
			return Transaction{}, fmt.Errorf("parse account id: %w", err)
		}
		revLines = append(revLines, TransactionLine{
			ID:            uuid.New(),
			TransactionID: revID,
			AccountID:     accID,
			Amount:        amount.Neg(),
			Note:          note.String,
			Transaction: Transaction{
				ID:          revID,
				Ref:         "REV-" + origRef,
				Time:        at.UTC(),
				Description: fmt.Sprintf("Reversal of %s: %s", txID.String(), reason),
			},
		})
	}
	if err := txRows.Err(); err != nil {
		return Transaction{}, err
	}
	if len(revLines) == 0 {
		return Transaction{}, fmt.Errorf("transaction %s not found: %w", txID, sql.ErrNoRows)
	}

	created, err := s.AddTransactions(ctx, revLines)
	if err != nil {
		return Transaction{}, err
	}
	return created[0], nil
}
```

## Usage Sketch

```go
ctx := context.Background()
store, err := OpenOrCreate(ctx, "./ledger.db")
if err != nil {
    panic(err)
}
defer store.Close()

cash, err := store.GetAccount(ctx, "asset")
revenue, err := store.GetAccount(ctx, "income")

// Rename an account and record who changed it and why
updatedCash, err := store.UpdateAccount(ctx, cash.ID, "cash_on_hand", nil, "alice", "clarify account name")
history, err := store.GetAccountHistory(ctx, updatedCash.ID)

txID := uuid.New()
now := time.Now().UTC()

txs, err := store.AddTransactions(ctx, []TransactionLine{
    {ID: uuid.New(), TransactionID: txID, AccountID: updatedCash.ID, Amount: decimal.RequireFromString("100.00"), Note: "debit", Transaction: Transaction{ID: txID, Ref: "INV-1", Time: now, Description: "Sale"}},
    {ID: uuid.New(), TransactionID: txID, AccountID: revenue.ID, Amount: decimal.RequireFromString("-100.00"), Note: "credit", Transaction: Transaction{ID: txID, Ref: "INV-1", Time: now, Description: "Sale"}},
})
rev, err := store.Reversal(ctx, txs[0].ID, "customer refund", now)
```