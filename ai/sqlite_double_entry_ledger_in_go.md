# SQLite Double-Entry Ledger in Go (`github.com/m-rap/ledger-go`)

Here is a Go implementation using SQLite (`database/sql` + `github.com/mattn/go-sqlite3`) and `github.com/shopspring/decimal` that uses an append-only `account_history` table with a `current_account` view as the source of truth for accounts.

## Module & Layout

* **Module path (`go.mod`):** `github.com/m-rap/ledger-go`
* **Root package:** `package ledger` (no `/ledger` subpackage path needed when importing `github.com/m-rap/ledger-go`)
* **GraphQL package:** `graph/` (generated input models live in `graph/model/models_gen.go` to avoid redeclarations in root `package ledger`)

## Schema & Model Notes

* **Append-only `account_history` as source of truth:** Replaces the separate mutable `account` table. Each row stores `prev_hist_id` (forming a linked list of revisions per `account_id`) along with `name` and `parent_id`—no duplicated `old_name` or `old_parent_id` columns.
* **`current_account` view:** Exposes the latest row per `account_id` (the row whose `id` is not referenced as any other row's `prev_hist_id`) so `GetAccount` and `GetTransactions` can query current state cleanly.
* **Exact decimal amounts:** `transaction_line.amount` is stored as `TEXT NOT NULL` and mapped to `decimal.Decimal` from `github.com/shopspring/decimal` to avoid floating-point rounding.
* **Foreign keys & UUIDs:** Enables `PRAGMA foreign_keys = ON;` on open and stores UUIDs as 16-byte `BLOB`s (`uuid.UUID[:]`). Because SQLite foreign keys cannot reference a `VIEW` directly, `AddTransactions` validates that each `account_id` exists in `current_account` inside the write transaction.
* **`TransactionLine` embedding:** Keeps your struct names while populating `TransactionID` / `AccountID` explicitly.

## Ledger Implementation (`store.go`)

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

CREATE TABLE IF NOT EXISTS account_history (
	id BLOB PRIMARY KEY,
	account_id BLOB NOT NULL,
	prev_hist_id BLOB UNIQUE,
	action TEXT NOT NULL, -- 'CREATE' or 'UPDATE'
	name TEXT NOT NULL,
	parent_id BLOB,
	changed_by TEXT,
	reason TEXT,
	datetime_ms INTEGER NOT NULL,
	FOREIGN KEY (prev_hist_id) REFERENCES account_history(id)
);

CREATE VIEW IF NOT EXISTS current_account AS
SELECT
	h.account_id AS id,
	h.id AS hist_id,
	h.prev_hist_id,
	h.name,
	h.parent_id,
	(
		SELECT MIN(c.datetime_ms)
		FROM account_history c
		WHERE c.account_id = h.account_id
	) AS datetime_ms,
	h.datetime_ms AS updated_ms
FROM account_history h
WHERE NOT EXISTS (
	SELECT 1
	FROM account_history next_h
	WHERE next_h.prev_hist_id = h.id
);

CREATE TABLE IF NOT EXISTS transaction_line (
	id BLOB PRIMARY KEY,
	transaction_id BLOB NOT NULL,
	account_id BLOB NOT NULL,
	amount TEXT NOT NULL,
	note TEXT,
	FOREIGN KEY (transaction_id) REFERENCES transaction(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_transaction_year_month ON transaction(year, month);
CREATE INDEX IF NOT EXISTS idx_line_transaction_id ON transaction_line(transaction_id);
CREATE INDEX IF NOT EXISTS idx_line_account_id ON transaction_line(account_id);
CREATE INDEX IF NOT EXISTS idx_account_history_account_id ON account_history(account_id, datetime_ms);
CREATE INDEX IF NOT EXISTS idx_account_history_prev_hist_id ON account_history(prev_hist_id);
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
	HistID    uuid.UUID
	Name      string
	Time      time.Time
	UpdatedAt time.Time
}

type AccountHistory struct {
	ID         uuid.UUID
	AccountID  uuid.UUID
	PrevHistID *uuid.UUID
	Action     string // "CREATE" or "UPDATE"
	Name       string
	ParentID   *uuid.UUID
	ChangedBy  string
	Reason     string
	Time       time.Time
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

// AddAccount appends a CREATE entry to account_history with prev_hist_id = NULL.
func (s *Store) AddAccount(ctx context.Context, acc Account) (Account, error) {
	if acc.Name == "" {
		return Account{}, errors.New("account name is required")
	}
	if acc.ID == uuid.Nil {
		acc.ID = uuid.New()
	}
	if acc.Time.IsZero() {
		acc.Time = time.Now().UTC()
	} else {
		acc.Time = acc.Time.UTC()
	}
	acc.UpdatedAt = acc.Time
	acc.HistID = uuid.New()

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

	// Ensure no active account already uses this name.
	var existingID []byte
	err = txDB.QueryRowContext(
		ctx,
		`SELECT id FROM current_account WHERE name = ? LIMIT 1`,
		acc.Name,
	).Scan(&existingID)
	if err == nil {
		return Account{}, fmt.Errorf("account name %q already exists", acc.Name)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Account{}, fmt.Errorf("check existing account name: %w", err)
	}

	_, err = txDB.ExecContext(
		ctx,
		`INSERT INTO account_history
			(id, account_id, prev_hist_id, action, name, parent_id, changed_by, reason, datetime_ms)
		 VALUES (?, ?, NULL, 'CREATE', ?, ?, 'system', 'initial creation', ?)`,
		acc.HistID[:], acc.ID[:], acc.Name, parentBlob, acc.Time.UnixMilli(),
	)
	if err != nil {
		return Account{}, fmt.Errorf("insert account history: %w", err)
	}

	if err := txDB.Commit(); err != nil {
		return Account{}, fmt.Errorf("commit tx: %w", err)
	}
	return acc, nil
}

// UpdateAccount appends an UPDATE entry linked to the current head via prev_hist_id.
func (s *Store) UpdateAccount(ctx context.Context, id uuid.UUID, newName string, newParentID *uuid.UUID, changedBy, reason string) (Account, error) {
	if id == uuid.Nil {
		return Account{}, errors.New("account ID is required")
	}
	if newName == "" {
		return Account{}, errors.New("new account name is required")
	}
	now := time.Now().UTC()

	txDB, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Account{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = txDB.Rollback() }()

	var prevHistBytes []byte
	err = txDB.QueryRowContext(
		ctx,
		`SELECT hist_id FROM current_account WHERE id = ?`,
		id[:],
	).Scan(&prevHistBytes)
	if err != nil {
		return Account{}, fmt.Errorf("load current account for update: %w", err)
	}

	// Ensure newName is not taken by another active account.
	var conflictID []byte
	err = txDB.QueryRowContext(
		ctx,
		`SELECT id FROM current_account WHERE name = ? AND id != ? LIMIT 1`,
		newName, id[:],
	).Scan(&conflictID)
	if err == nil {
		return Account{}, fmt.Errorf("account name %q already exists", newName)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Account{}, fmt.Errorf("check account name conflict: %w", err)
	}

	var newParentBlob any
	if newParentID != nil && *newParentID != uuid.Nil {
		newParentBlob = (*newParentID)[:]
	}

	histID := uuid.New()
	_, err = txDB.ExecContext(
		ctx,
		`INSERT INTO account_history
			(id, account_id, prev_hist_id, action, name, parent_id, changed_by, reason, datetime_ms)
		 VALUES (?, ?, ?, 'UPDATE', ?, ?, ?, ?, ?)`,
		histID[:], id[:], prevHistBytes, newName, newParentBlob, changedBy, reason, now.UnixMilli(),
	)
	if err != nil {
		return Account{}, fmt.Errorf("insert account history update: %w", err)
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
		`SELECT id, account_id, prev_hist_id, action, name, parent_id, changed_by, reason, datetime_ms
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
		var idBytes, accBytes, prevBytes, parentBytes []byte
		var action, name string
		var changedBy, reason sql.NullString
		var ms int64

		if err := rows.Scan(
			&idBytes, &accBytes, &prevBytes, &action,
			&name, &parentBytes, &changedBy, &reason, &ms,
		); err != nil {
			return nil, fmt.Errorf("scan account history row: %w", err)
		}

		hID, _ := uuid.FromBytes(idBytes)
		aID, _ := uuid.FromBytes(accBytes)
		entry := AccountHistory{
			ID:        hID,
			AccountID: aID,
			Action:    action,
			Name:      name,
			ChangedBy: changedBy.String,
			Reason:    reason.String,
			Time:      time.UnixMilli(ms).UTC(),
		}
		if len(prevBytes) > 0 {
			pid, _ := uuid.FromBytes(prevBytes)
			entry.PrevHistID = &pid
		}
		if len(parentBytes) > 0 {
			pid, _ := uuid.FromBytes(parentBytes)
			entry.ParentID = &pid
		}
		history = append(history, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate account history: %w", err)
	}
	return history, nil
}

// GetAccount fetches the current version of an account by name and resolves its parent chain.
func (s *Store) GetAccount(ctx context.Context, name string) (Account, error) {
	row := s.db.QueryRowContext(
		ctx,
		`SELECT id, hist_id, name, parent_id, datetime_ms, updated_ms
		 FROM current_account
		 WHERE name = ?`,
		name,
	)
	return s.scanAccountWithParent(ctx, row)
}

func (s *Store) getAccountByID(ctx context.Context, id uuid.UUID) (Account, error) {
	row := s.db.QueryRowContext(
		ctx,
		`SELECT id, hist_id, name, parent_id, datetime_ms, updated_ms
		 FROM current_account
		 WHERE id = ?`,
		id[:],
	)
	return s.scanAccountWithParent(ctx, row)
}

func (s *Store) scanAccountWithParent(ctx context.Context, row *sql.Row) (Account, error) {
	var idBytes, histIDBytes, parentBytes []byte
	var name string
	var createdMS, updatedMS int64

	if err := row.Scan(&idBytes, &histIDBytes, &name, &parentBytes, &createdMS, &updatedMS); err != nil {
		return Account{}, err
	}

	id, err := uuid.FromBytes(idBytes)
	if err != nil {
		return Account{}, fmt.Errorf("parse account id: %w", err)
	}
	histID, err := uuid.FromBytes(histIDBytes)
	if err != nil {
		return Account{}, fmt.Errorf("parse hist id: %w", err)
	}

	acc := Account{
		ID:        id,
		HistID:    histID,
		Name:      name,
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
// verifies double-entry balance (sum of Amount == 0 per transaction), checks that
// referenced accounts exist in current_account, and writes everything atomically.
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
			var exists int
			err := txDB.QueryRowContext(
				ctx,
				`SELECT 1 FROM current_account WHERE id = ?`,
				l.AccountID[:],
			).Scan(&exists)
			if err != nil {
				return nil, fmt.Errorf("account %s not found: %w", l.AccountID, err)
			}

			_, err = txDB.ExecContext(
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
			a.id, a.hist_id, a.name, a.parent_id, a.datetime_ms, a.updated_ms
		FROM transaction t
		JOIN transaction_line l ON l.transaction_id = t.id
		JOIN current_account a ON a.id = l.account_id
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

	for rows.Next() {
		var tIDBytes, lIDBytes, lTxIDBytes, lAccIDBytes, aIDBytes, aHistIDBytes, aParentBytes []byte
		var ref, desc, note, amountStr sql.NullString
		var tMS, aMS, aUpdatedMS int64
		var accName string

		if err := rows.Scan(
			&tIDBytes, &ref, &desc, &tMS,
			&lIDBytes, &lTxIDBytes, &lAccIDBytes, &amountStr, &note,
			&aIDBytes, &aHistIDBytes, &accName, &aParentBytes, &aMS, &aUpdatedMS,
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
		aHistID, _ := uuid.FromBytes(aHistIDBytes)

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
			HistID:    aHistID,
			Name:      accName,
			Time:      time.UnixMilli(aMS).UTC(),
			UpdatedAt: time.UnixMilli(aUpdatedMS).UTC(),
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

	var origRef string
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

// Rename an account by appending a new history row linked via prev_hist_id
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

---

## GraphQL API (`gqlgen`)

A GraphQL layer built with **`gqlgen`** (`github.com/99designs/gqlgen`), using custom scalars for `UUID`, `Decimal` (`shopspring/decimal`), and `Time` so money and IDs never lose precision in JSON.

### 1. `gqlgen.yml`

```yaml
schema:
  - graph/schema.graphqls

exec:
  filename: graph/generated.go
  package: graph

model:
  filename: graph/model/models_gen.go
  package: model

resolver:
  layout: follow-schema
  dir: graph
  package: graph
  filename_template: "{name}.resolvers.go"

models:
  UUID:
    model:
      - github.com/google/uuid.UUID
  Decimal:
    model:
      - github.com/shopspring/decimal.Decimal
  Time:
    model:
      - time.Time
  Account:
    model:
      - github.com/m-rap/ledger-go.Account
  AccountHistory:
    model:
      - github.com/m-rap/ledger-go.AccountHistory
  Transaction:
    model:
      - github.com/m-rap/ledger-go.Transaction
  TransactionLine:
    model:
      - github.com/m-rap/ledger-go.TransactionLine
```

### 2. GraphQL Schema (`graph/schema.graphqls`)

```graphql
scalar UUID
scalar Decimal
scalar Time

type Account {
  id: UUID!
  name: String!
  parent: Account
  time: Time!
  latestHistID: UUID!
  history: [AccountHistory!]!
}

type AccountHistory {
  id: UUID!
  accountID: UUID!
  prevHistID: UUID
  op: String!
  name: String!
  parentID: UUID
  changedAt: Time!
}

type Transaction {
  id: UUID!
  ref: String!
  description: String
  time: Time!
  lines: [TransactionLine!]!
}

type TransactionLine {
  id: UUID!
  transactionID: UUID!
  accountID: UUID!
  account: Account!
  amount: Decimal!
  note: String
}

input CreateAccountInput {
  name: String!
  parentID: UUID
}

input UpdateAccountInput {
  accountID: UUID!
  prevHistID: UUID!
  name: String!
  parentID: UUID
}

input TransactionLineInput {
  transactionID: UUID
  ref: String!
  description: String
  time: Time
  accountID: UUID!
  amount: Decimal!
  note: String
}

input ReversalInput {
  transactionID: UUID!
  reason: String!
  at: Time
}

type Query {
  account(name: String!): Account
  accountHistory(accountID: UUID!): [AccountHistory!]!
  transactions(year: Int, month: Int, accountID: UUID): [Transaction!]!
}

type Mutation {
  addAccount(input: CreateAccountInput!): Account!
  updateAccount(input: UpdateAccountInput!): Account!
  addTransactions(lines: [TransactionLineInput!]!): [Transaction!]!
  reverseTransaction(input: ReversalInput!): Transaction!
}
```

### 3. Custom Scalars (`graph/scalars.go`)

```go
package graph

import (
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/99designs/gqlgen/graphql"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

func MarshalUUID(id uuid.UUID) graphql.Marshaler {
	return graphql.WriterFunc(func(w io.Writer) {
		_, _ = io.WriteString(w, strconv.Quote(id.String()))
	})
}

func UnmarshalUUID(v any) (uuid.UUID, error) {
	s, ok := v.(string)
	if !ok {
		return uuid.Nil, fmt.Errorf("UUID must be a string, got %T", v)
	}
	return uuid.Parse(s)
}

func MarshalDecimal(d decimal.Decimal) graphql.Marshaler {
	return graphql.WriterFunc(func(w io.Writer) {
		_, _ = io.WriteString(w, strconv.Quote(d.String()))
	})
}

func UnmarshalDecimal(v any) (decimal.Decimal, error) {
	switch val := v.(type) {
	case string:
		return decimal.NewFromString(val)
	default:
		return decimal.Zero, fmt.Errorf("Decimal must be a string, got %T", v)
	}
}

func MarshalTime(t time.Time) graphql.Marshaler {
	return graphql.WriterFunc(func(w io.Writer) {
		_, _ = io.WriteString(w, strconv.Quote(t.UTC().Format(time.RFC3339Nano)))
	})
}

func UnmarshalTime(v any) (time.Time, error) {
	s, ok := v.(string)
	if !ok {
		return time.Time{}, fmt.Errorf("Time must be an RFC3339 string, got %T", v)
	}
	return time.Parse(time.RFC3339Nano, s)
}
```

### 4. Resolver Root (`graph/resolver.go`)

```go
package graph

import ledger "github.com/m-rap/ledger-go"

type Resolver struct {
	Store *ledger.Store
}
```

### 5. Generated Resolver Implementations (`graph/schema.resolvers.go`)

After running `go run github.com/99designs/gqlgen generate`, implement the methods in `graph/schema.resolvers.go` (modern `gqlgen` generates `*Resolver` methods rather than separate `queryResolver`/`mutationResolver` structs):

```go
package graph

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	ledger "github.com/m-rap/ledger-go"
	"github.com/m-rap/ledger-go/graph/model"
)

// Queries

func (r *Resolver) Account(ctx context.Context, name string) (*ledger.Account, error) {
	acc, err := r.Store.GetAccount(ctx, name)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &acc, nil
}

func (r *Resolver) AccountHistory(ctx context.Context, accountID uuid.UUID) ([]ledger.AccountHistory, error) {
	return r.Store.GetAccountHistory(ctx, accountID)
}

func (r *Resolver) Transactions(ctx context.Context, year *int, month *int, accountID *uuid.UUID) ([]ledger.Transaction, error) {
	var y, m int
	var accID uuid.UUID
	if year != nil {
		y = *year
	}
	if month != nil {
		m = *month
	}
	if accountID != nil {
		accID = *accountID
	}
	return r.Store.GetTransactions(ctx, y, m, accID)
}

// Mutations

func (r *Resolver) AddAccount(ctx context.Context, input model.CreateAccountInput) (*ledger.Account, error) {
	acc := ledger.Account{
		ID:   uuid.New(),
		Name: input.Name,
		Time: time.Now().UTC(),
	}
	if input.ParentID != nil {
		acc.Parent = &ledger.Account{ID: *input.ParentID}
	}
	created, err := r.Store.AddAccount(ctx, acc)
	if err != nil {
		return nil, err
	}
	return &created, nil
}

func (r *Resolver) UpdateAccount(ctx context.Context, input model.UpdateAccountInput) (*ledger.Account, error) {
	updated, err := r.Store.UpdateAccount(ctx, input.AccountID, input.Name, input.ParentID, "graphql", "update via api")
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

func (r *Resolver) AddTransactions(ctx context.Context, lines []*model.TransactionLineInput) ([]ledger.Transaction, error) {
	in := make([]ledger.TransactionLine, 0, len(lines))
	for _, l := range lines {
		var txID uuid.UUID
		if l.TransactionID != nil {
			txID = *l.TransactionID
		}
		ts := time.Now().UTC()
		if l.Time != nil {
			ts = l.Time.UTC()
		}
		var desc, note string
		if l.Description != nil {
			desc = *l.Description
		}
		if l.Note != nil {
			note = *l.Note
		}
		in = append(in, ledger.TransactionLine{
			ID:            uuid.New(),
			TransactionID: txID,
			AccountID:     l.AccountID,
			Amount:        l.Amount,
			Note:          note,
			Transaction: ledger.Transaction{
				ID:          txID,
				Ref:         l.Ref,
				Description: desc,
				Time:        ts,
			},
		})
	}
	return r.Store.AddTransactions(ctx, in)
}

func (r *Resolver) ReverseTransaction(ctx context.Context, input model.ReversalInput) (*ledger.Transaction, error) {
	at := time.Now().UTC()
	if input.At != nil {
		at = input.At.UTC()
	}
	rev, err := r.Store.Reversal(ctx, input.TransactionID, input.Reason, at)
	if err != nil {
		return nil, err
	}
	return &rev, nil
}

// Field resolver for Account.history
func (r *Resolver) History(ctx context.Context, obj *ledger.Account) ([]ledger.AccountHistory, error) {
	return r.Store.GetAccountHistory(ctx, obj.ID)
}
```

### 6. HTTP Server (`cmd/server/main.go`)

```go
package main

import (
	"context"
	"log"
	"net/http"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/playground"
	ledger "github.com/m-rap/ledger-go"
	"github.com/m-rap/ledger-go/graph"
)

func main() {
	store, err := ledger.OpenOrCreate(context.Background(), "./ledger.db")
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer store.Close()

	srv := handler.NewDefaultServer(graph.NewExecutableSchema(graph.Config{
		Resolvers: &graph.Resolver{Store: store},
	}))

	http.Handle("/", playground.Handler("Ledger GraphQL", "/query"))
	http.Handle("/query", srv)

	log.Println("GraphQL server listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
```

### Setup Commands

```bash
rm -f model_gen.go graph/model_gen.go
go get github.com/99designs/gqlgen
go run github.com/99designs/gqlgen generate
go build ./...
go run ./cmd/server
```