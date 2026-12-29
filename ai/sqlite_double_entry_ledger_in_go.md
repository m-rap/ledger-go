# SQLite Double-Entry Ledger in Go (`github.com/m-rap/ledger-go`)

Here is a Go implementation using SQLite (`database/sql` + `github.com/mattn/go-sqlite3`) and `github.com/shopspring/decimal` that uses an append-only `ldg_account_history` table with a `ldg_current_account` view as the source of truth for accounts, scoped by `ledger_id` with a `LedgerRouter` abstraction for future per-ledger database separation.

## Module & Layout

* **Module path (`go.mod`):** `github.com/m-rap/ledger-go`
* **Root package:** `package ledger` (no `/ledger` subpackage path needed when importing `github.com/m-rap/ledger-go`)
* **GraphQL package:** `graph/` (generated input models live in `graph/model/models_gen.go` to avoid redeclarations in root `package ledger`)

## Schema & Model Notes

* **Append-only `ldg_account_history` as source of truth:** Each row stores `prev_hist_id` (forming a linked list of revisions per `account_id`) along with `ledger_id`, `name`, and `parent_id`—no duplicated `old_name` or `old_parent_id` columns.
* **`ldg_current_account` view:** Exposes the latest row per `account_id` (the row whose `id` is not referenced as any other row's `prev_hist_id`) including `ledger_id`, so `GetAccount` and `GetTransactions` can query current state cleanly.
* **Multi-ledger via `ldg_ledger` + `ledger_id`:** Account name uniqueness, account history, and transactions are scoped to `ledger_id` in the default single-DB setup.
* **Cross-ledger connector (`ref` as `transfer_id`):** `ref` is treated as the machine `transfer_id` and indexed uniquely per `(ledger_id, ref, leg_kind)`. Human labels belong in `description` or `external_ref`. Reversals preserve `ref` and mark `leg_kind = 'REVERSAL'` with `reverses_tx_id`. For multi-DB setups, `ldg_cross_ledger_transfer` lives in the control DB (since SQLite cannot enforce `FOREIGN KEY` constraints across separate `.db` files).
* **Exact decimal amounts:** `ldg_transaction_line.amount` is stored as `TEXT NOT NULL` and mapped to `decimal.Decimal` from `github.com/shopspring/decimal` to avoid floating-point rounding.
* **Foreign keys & UUIDs:** Enables `PRAGMA foreign_keys = ON;` on open, configures WAL + busy timeout via DSN, and stores UUIDs as 16-byte `BLOB`s (`uuid.UUID[:]`). Because SQLite foreign keys cannot reference a `VIEW` directly, `AddTransactions` validates that each `account_id` exists in `ldg_current_account` inside the write transaction.
* **`TransactionLine` embedding:** Keeps your struct names while populating `TransactionID` / `AccountID` explicitly.

## Ledger Implementation (`store.go`)

```go
package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	_ "github.com/mattn/go-sqlite3"
	"github.com/shopspring/decimal"
)

const schemaSQL = `
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS ldg_ledger (
	id BLOB PRIMARY KEY,
	slug TEXT NOT NULL UNIQUE,
	name TEXT NOT NULL,
	currency TEXT NOT NULL DEFAULT 'USD',
	created_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS ldg_transaction (
	id BLOB PRIMARY KEY,
	ledger_id BLOB NOT NULL,
	ref TEXT NOT NULL, -- transfer_id / correlation_id
	external_ref TEXT,
	leg_kind TEXT NOT NULL DEFAULT 'POST', -- 'POST' or 'REVERSAL'
	reverses_tx_id BLOB,
	description TEXT,
	datetime_ms INTEGER NOT NULL,
	year INTEGER NOT NULL,
	month INTEGER NOT NULL,
	FOREIGN KEY (ledger_id) REFERENCES ldg_ledger(id)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_transaction_ledger_ref
	ON ldg_transaction(ledger_id, ref, leg_kind);

CREATE TABLE IF NOT EXISTS ldg_cross_ledger_transfer (
	ref TEXT PRIMARY KEY, -- shared transfer_id
	source_ledger_id BLOB NOT NULL,
	target_ledger_id BLOB NOT NULL,
	idempotency_key TEXT UNIQUE,
	status TEXT NOT NULL, -- 'PENDING', 'POSTED', 'REVERSED', 'FAILED'
	fx_rate TEXT,
	created_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS ldg_account_history (
	id BLOB PRIMARY KEY,
	ledger_id BLOB NOT NULL,
	account_id BLOB NOT NULL,
	prev_hist_id BLOB UNIQUE,
	action TEXT NOT NULL, -- 'CREATE' or 'UPDATE'
	name TEXT NOT NULL,
	parent_id BLOB,
	changed_by TEXT,
	reason TEXT,
	datetime_ms INTEGER NOT NULL,
	FOREIGN KEY (ledger_id) REFERENCES ldg_ledger(id),
	FOREIGN KEY (prev_hist_id) REFERENCES ldg_account_history(id)
);

CREATE VIEW IF NOT EXISTS ldg_current_account AS
SELECT
	h.ledger_id,
	h.account_id AS id,
	h.id AS hist_id,
	h.prev_hist_id,
	h.name,
	h.parent_id,
	(
		SELECT MIN(c.datetime_ms)
		FROM ldg_account_history c
		WHERE c.account_id = h.account_id
	) AS datetime_ms,
	h.datetime_ms AS updated_ms
FROM ldg_account_history h
WHERE NOT EXISTS (
	SELECT 1
	FROM ldg_account_history next_h
	WHERE next_h.prev_hist_id = h.id
);

CREATE TABLE IF NOT EXISTS ldg_transaction_line (
	id BLOB PRIMARY KEY,
	transaction_id BLOB NOT NULL,
	account_id BLOB NOT NULL,
	amount TEXT NOT NULL,
	note TEXT,
	FOREIGN KEY (transaction_id) REFERENCES ldg_transaction(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_transaction_ledger_year_month ON ldg_transaction(ledger_id, year, month);
CREATE INDEX IF NOT EXISTS idx_line_transaction_id ON ldg_transaction_line(transaction_id);
CREATE INDEX IF NOT EXISTS idx_line_account_id ON ldg_transaction_line(account_id);
CREATE INDEX IF NOT EXISTS idx_account_history_ledger_account ON ldg_account_history(ledger_id, account_id, datetime_ms);
CREATE INDEX IF NOT EXISTS idx_account_history_prev_hist_id ON ldg_account_history(prev_hist_id);
`

var (
	ErrLedgerNotFound   = errors.New("ledger not found")
	ErrAccountConflict  = errors.New("account history conflict")
	ErrUnbalancedTx     = errors.New("transaction is unbalanced")
	ErrDuplicateAccount = errors.New("account name already exists in ledger")
)

type Ledger struct {
	ID        uuid.UUID
	Slug      string
	Name      string
	Currency  string
	CreatedAt time.Time
}

type Transaction struct {
	ID           uuid.UUID
	LedgerID     uuid.UUID
	Ref          string
	ExternalRef  string
	LegKind      string // "POST" or "REVERSAL"
	ReversesTxID *uuid.UUID
	Time         time.Time
	Description  string
	Lines        []TransactionLine
}

type Account struct {
	Parent    *Account
	ID        uuid.UUID
	LedgerID  uuid.UUID
	HistID    uuid.UUID
	Name      string
	Time      time.Time
	UpdatedAt time.Time
}

type AccountHistory struct {
	ID         uuid.UUID
	LedgerID   uuid.UUID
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

// BuildSQLiteDSN configures WAL, foreign keys, and busy timeout for go-sqlite3.
func BuildSQLiteDSN(dbPath string) string {
	if strings.Contains(dbPath, "?") {
		return dbPath
	}
	q := url.Values{}
	q.Set("_journal_mode", "WAL")
	q.Set("_synchronous", "NORMAL")
	q.Set("_foreign_keys", "ON")
	q.Set("_busy_timeout", "5000")
	return dbPath + "?" + q.Encode()
}

// ConfigurePool sets conservative pool limits for SQLite WAL workloads.
func ConfigurePool(db *sql.DB) {
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(30 * time.Minute)
}

// OpenOrCreate opens (or creates) the SQLite database at dbPath and initializes the schema.
func OpenOrCreate(ctx context.Context, dbPath string) (*Store, error) {
	db, err := sql.Open("sqlite3", BuildSQLiteDSN(dbPath))
	if err != nil {
		return nil, fmt.Errorf("open sqlite db: %w", err)
	}
	ConfigurePool(db)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite db: %w", err)
	}
	if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init schema: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

// CreateLedger inserts a new ledger and seeds its default root accounts atomically.
func (s *Store) CreateLedger(ctx context.Context, slug, name, currency string) (Ledger, error) {
	if slug == "" || name == "" {
		return Ledger{}, errors.New("ledger slug and name are required")
	}
	if currency == "" {
		currency = "USD"
	}
	now := time.Now().UTC()
	l := Ledger{
		ID:        uuid.New(),
		Slug:      slug,
		Name:      name,
		Currency:  currency,
		CreatedAt: now,
	}

	txDB, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Ledger{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = txDB.Rollback() }()

	if _, err := txDB.ExecContext(
		ctx,
		`INSERT INTO ldg_ledger (id, slug, name, currency, created_ms) VALUES (?, ?, ?, ?, ?)`,
		l.ID[:], l.Slug, l.Name, l.Currency, now.UnixMilli(),
	); err != nil {
		return Ledger{}, fmt.Errorf("insert ledger: %w", err)
	}

	for _, rootName := range initialAccounts {
		histID := uuid.New()
		accID := uuid.New()
		if _, err := txDB.ExecContext(
			ctx,
			`INSERT INTO ldg_account_history
				(id, ledger_id, account_id, prev_hist_id, action, name, parent_id, changed_by, reason, datetime_ms)
			 VALUES (?, ?, ?, NULL, 'CREATE', ?, NULL, 'system', 'initial root account', ?)`,
			histID[:], l.ID[:], accID[:], rootName, now.UnixMilli(),
		); err != nil {
			return Ledger{}, fmt.Errorf("seed root %q: %w", rootName, err)
		}
	}

	if err := txDB.Commit(); err != nil {
		return Ledger{}, fmt.Errorf("commit tx: %w", err)
	}
	return l, nil
}

func (s *Store) GetLedgerBySlug(ctx context.Context, slug string) (Ledger, error) {
	var idBytes []byte
	var name, currency string
	var createdMS int64
	err := s.db.QueryRowContext(
		ctx,
		`SELECT id, name, currency, created_ms FROM ldg_ledger WHERE slug = ?`,
		slug,
	).Scan(&idBytes, &name, &currency, &createdMS)
	if errors.Is(err, sql.ErrNoRows) {
		return Ledger{}, ErrLedgerNotFound
	}
	if err != nil {
		return Ledger{}, err
	}
	id, _ := uuid.FromBytes(idBytes)
	return Ledger{
		ID:        id,
		Slug:      slug,
		Name:      name,
		Currency:  currency,
		CreatedAt: time.UnixMilli(createdMS).UTC(),
	}, nil
}

// AddAccount appends a CREATE entry to ldg_account_history scoped to ledgerID.
func (s *Store) AddAccount(ctx context.Context, ledgerID uuid.UUID, acc Account) (Account, error) {
	if ledgerID == uuid.Nil {
		return Account{}, errors.New("ledger ID is required")
	}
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
	acc.LedgerID = ledgerID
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

	var existingID []byte
	err = txDB.QueryRowContext(
		ctx,
		`SELECT id FROM ldg_current_account WHERE ledger_id = ? AND name = ? LIMIT 1`,
		ledgerID[:], acc.Name,
	).Scan(&existingID)
	if err == nil {
		return Account{}, fmt.Errorf("%w: %q", ErrDuplicateAccount, acc.Name)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Account{}, fmt.Errorf("check existing account name: %w", err)
	}

	_, err = txDB.ExecContext(
		ctx,
		`INSERT INTO ldg_account_history
			(id, ledger_id, account_id, prev_hist_id, action, name, parent_id, changed_by, reason, datetime_ms)
		 VALUES (?, ?, ?, NULL, 'CREATE', ?, ?, 'system', 'initial creation', ?)`,
		acc.HistID[:], ledgerID[:], acc.ID[:], acc.Name, parentBlob, acc.Time.UnixMilli(),
	)
	if err != nil {
		return Account{}, fmt.Errorf("insert account history: %w", err)
	}
	if err := txDB.Commit(); err != nil {
		return Account{}, fmt.Errorf("commit tx: %w", err)
	}
	return acc, nil
}

// UpdateAccount appends an UPDATE entry only if the current head matches expectedPrevHistID (when non-nil).
func (s *Store) UpdateAccount(
	ctx context.Context,
	ledgerID, id uuid.UUID,
	expectedPrevHistID *uuid.UUID,
	newName string,
	newParentID *uuid.UUID,
	changedBy, reason string,
) (Account, error) {
	if ledgerID == uuid.Nil || id == uuid.Nil {
		return Account{}, errors.New("ledger ID and account ID are required")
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
		`SELECT hist_id FROM ldg_current_account WHERE ledger_id = ? AND id = ?`,
		ledgerID[:], id[:],
	).Scan(&prevHistBytes)
	if err != nil {
		return Account{}, fmt.Errorf("load current account for update: %w", err)
	}

	if expectedPrevHistID != nil && *expectedPrevHistID != uuid.Nil {
		currentHistID, err := uuid.FromBytes(prevHistBytes)
		if err != nil {
			return Account{}, fmt.Errorf("parse current hist_id: %w", err)
		}
		if currentHistID != *expectedPrevHistID {
			return Account{}, fmt.Errorf("%w: expected %s, got %s", ErrAccountConflict, *expectedPrevHistID, currentHistID)
		}
	}

	var conflictID []byte
	err = txDB.QueryRowContext(
		ctx,
		`SELECT id FROM ldg_current_account WHERE ledger_id = ? AND name = ? AND id != ? LIMIT 1`,
		ledgerID[:], newName, id[:],
	).Scan(&conflictID)
	if err == nil {
		return Account{}, fmt.Errorf("%w: %q", ErrDuplicateAccount, newName)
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
		`INSERT INTO ldg_account_history
			(id, ledger_id, account_id, prev_hist_id, action, name, parent_id, changed_by, reason, datetime_ms)
		 VALUES (?, ?, ?, ?, 'UPDATE', ?, ?, ?, ?, ?)`,
		histID[:], ledgerID[:], id[:], prevHistBytes, newName, newParentBlob, changedBy, reason, now.UnixMilli(),
	)
	if err != nil {
		return Account{}, fmt.Errorf("insert account history update: %w", err)
	}
	if err := txDB.Commit(); err != nil {
		return Account{}, fmt.Errorf("commit tx: %w", err)
	}
	return s.GetAccountByID(ctx, ledgerID, id)
}

func (s *Store) GetAccount(ctx context.Context, ledgerID uuid.UUID, name string) (Account, error) {
	row := s.db.QueryRowContext(
		ctx,
		`SELECT ledger_id, id, hist_id, name, parent_id, datetime_ms, updated_ms
		 FROM ldg_current_account
		 WHERE ledger_id = ? AND name = ?`,
		ledgerID[:], name,
	)
	return s.scanAccountWithParent(ctx, row)
}

func (s *Store) GetAccountByID(ctx context.Context, ledgerID, id uuid.UUID) (Account, error) {
	row := s.db.QueryRowContext(
		ctx,
		`SELECT ledger_id, id, hist_id, name, parent_id, datetime_ms, updated_ms
		 FROM ldg_current_account
		 WHERE ledger_id = ? AND id = ?`,
		ledgerID[:], id[:],
	)
	return s.scanAccountWithParent(ctx, row)
}

func (s *Store) scanAccountWithParent(ctx context.Context, row *sql.Row) (Account, error) {
	var ledgerBytes, idBytes, histIDBytes, parentBytes []byte
	var name string
	var createdMS, updatedMS int64

	if err := row.Scan(&ledgerBytes, &idBytes, &histIDBytes, &name, &parentBytes, &createdMS, &updatedMS); err != nil {
		return Account{}, err
	}

	lID, _ := uuid.FromBytes(ledgerBytes)
	id, _ := uuid.FromBytes(idBytes)
	histID, _ := uuid.FromBytes(histIDBytes)

	acc := Account{
		ID:        id,
		LedgerID:  lID,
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
		parent, err := s.GetAccountByID(ctx, lID, pid)
		if err != nil {
			return Account{}, fmt.Errorf("load parent account: %w", err)
		}
		acc.Parent = &parent
	}
	return acc, nil
}

func (s *Store) GetAccountHistory(ctx context.Context, ledgerID, accountID uuid.UUID) ([]AccountHistory, error) {
	rows, err := s.db.QueryContext(
		ctx,
		`SELECT id, ledger_id, account_id, prev_hist_id, action, name, parent_id, changed_by, reason, datetime_ms
		 FROM ldg_account_history
		 WHERE ledger_id = ? AND account_id = ?
		 ORDER BY datetime_ms ASC, id ASC`,
		ledgerID[:], accountID[:],
	)
	if err != nil {
		return nil, fmt.Errorf("query account history: %w", err)
	}
	defer rows.Close()

	var history []AccountHistory
	for rows.Next() {
		var idBytes, lBytes, accBytes, prevBytes, parentBytes []byte
		var action, name string
		var changedBy, reason sql.NullString
		var ms int64

		if err := rows.Scan(
			&idBytes, &lBytes, &accBytes, &prevBytes, &action,
			&name, &parentBytes, &changedBy, &reason, &ms,
		); err != nil {
			return nil, fmt.Errorf("scan account history row: %w", err)
		}

		hID, _ := uuid.FromBytes(idBytes)
		lID, _ := uuid.FromBytes(lBytes)
		aID, _ := uuid.FromBytes(accBytes)
		entry := AccountHistory{
			ID:        hID,
			LedgerID:  lID,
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
	return history, rows.Err()
}

// GetAccountBalance sums signed amounts for an account in ledgerID, optionally up to asOf.
func (s *Store) GetAccountBalance(ctx context.Context, ledgerID, accountID uuid.UUID, asOf *time.Time) (decimal.Decimal, error) {
	query := `
		SELECT l.amount
		FROM ldg_transaction_line l
		JOIN ldg_transaction t ON t.id = l.transaction_id
		WHERE t.ledger_id = ? AND l.account_id = ?
	`
	args := []any{ledgerID[:], accountID[:]}
	if asOf != nil && !asOf.IsZero() {
		query += ` AND t.datetime_ms <= ?`
		args = append(args, asOf.UTC().UnixMilli())
	}

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return decimal.Zero, fmt.Errorf("query balances: %w", err)
	}
	defer rows.Close()

	total := decimal.Zero
	for rows.Next() {
		var amtStr string
		if err := rows.Scan(&amtStr); err != nil {
			return decimal.Zero, fmt.Errorf("scan balance line: %w", err)
		}
		amt, err := decimal.NewFromString(amtStr)
		if err != nil {
			return decimal.Zero, fmt.Errorf("parse amount %q: %w", amtStr, err)
		}
		total = total.Add(amt)
	}
	return total, rows.Err()
}

// AddTransactions groups lines by TransactionID, verifies sum(Amount) == 0,
// validates accounts belong to ledgerID, and writes everything atomically.
func (s *Store) AddTransactions(ctx context.Context, ledgerID uuid.UUID, lines []TransactionLine) ([]Transaction, error) {
	if ledgerID == uuid.Nil {
		return nil, errors.New("ledger ID is required")
	}
	if len(lines) == 0 {
		return nil, errors.New("transaction lines cannot be empty")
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
			return nil, fmt.Errorf("%w: transaction %s sum=%s", ErrUnbalancedTx, txID, sum.String())
		}

		head := txLines[0].Transaction
		ts := head.Time
		if ts.IsZero() {
			ts = time.Now().UTC()
		} else {
			ts = ts.UTC()
		}
		legKind := head.LegKind
		if legKind == "" {
			legKind = "POST"
		}
		var revBlob any
		if head.ReversesTxID != nil && *head.ReversesTxID != uuid.Nil {
			revBlob = (*head.ReversesTxID)[:]
		}

		if _, err := txDB.ExecContext(
			ctx,
			`INSERT INTO ldg_transaction
				(id, ledger_id, ref, external_ref, leg_kind, reverses_tx_id, description, datetime_ms, year, month)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			txID[:], ledgerID[:], head.Ref, head.ExternalRef, legKind, revBlob,
			head.Description, ts.UnixMilli(), ts.Year(), int(ts.Month()),
		); err != nil {
			return nil, fmt.Errorf("insert transaction %s: %w", txID, err)
		}

		persistedLines := make([]TransactionLine, 0, len(txLines))
		for _, l := range txLines {
			var exists int
			if err := txDB.QueryRowContext(
				ctx,
				`SELECT 1 FROM ldg_current_account WHERE ledger_id = ? AND id = ?`,
				ledgerID[:], l.AccountID[:],
			).Scan(&exists); err != nil {
				return nil, fmt.Errorf("account %s not found in ledger %s: %w", l.AccountID, ledgerID, err)
			}

			if _, err := txDB.ExecContext(
				ctx,
				`INSERT INTO ldg_transaction_line (id, transaction_id, account_id, amount, note)
				 VALUES (?, ?, ?, ?, ?)`,
				l.ID[:], txID[:], l.AccountID[:], l.Amount.String(), l.Note,
			); err != nil {
				return nil, fmt.Errorf("insert line %s: %w", l.ID, err)
			}
			l.Transaction = Transaction{
				ID:           txID,
				LedgerID:     ledgerID,
				Ref:          head.Ref,
				ExternalRef:  head.ExternalRef,
				LegKind:      legKind,
				ReversesTxID: head.ReversesTxID,
				Time:         ts,
				Description:  head.Description,
			}
			persistedLines = append(persistedLines, l)
		}

		result = append(result, Transaction{
			ID:           txID,
			LedgerID:     ledgerID,
			Ref:          head.Ref,
			ExternalRef:  head.ExternalRef,
			LegKind:      legKind,
			ReversesTxID: head.ReversesTxID,
			Time:         ts,
			Description:  head.Description,
			Lines:        persistedLines,
		})
	}

	if err := txDB.Commit(); err != nil {
		return nil, fmt.Errorf("commit tx: %w", err)
	}
	return result, nil
}

// GetTransactions returns transactions in ledgerID matching optional filters (year > 0, month > 0, accountID != Nil).
func (s *Store) GetTransactions(ctx context.Context, ledgerID uuid.UUID, year, month int, accountID uuid.UUID) ([]Transaction, error) {
	query := `
		SELECT DISTINCT
			t.id, t.ledger_id, t.ref, t.external_ref, t.leg_kind, t.reverses_tx_id, t.description, t.datetime_ms,
			l.id, l.transaction_id, l.account_id, l.amount, l.note,
			a.id, a.hist_id, a.name, a.parent_id, a.datetime_ms, a.updated_ms
		FROM ldg_transaction t
		JOIN ldg_transaction_line l ON l.transaction_id = t.id
		JOIN ldg_current_account a ON a.id = l.account_id AND a.ledger_id = t.ledger_id
		WHERE t.ledger_id = ?
	`
	args := []any{ledgerID[:]}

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
			SELECT 1 FROM ldg_transaction_line l2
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
		var tIDBytes, tLedgerBytes, tRevBytes, lIDBytes, lTxIDBytes, lAccIDBytes, aIDBytes, aHistIDBytes, aParentBytes []byte
		var ref, extRef, legKind, desc, note, amountStr sql.NullString
		var tMS, aMS, aUpdatedMS int64
		var accName string

		if err := rows.Scan(
			&tIDBytes, &tLedgerBytes, &ref, &extRef, &legKind, &tRevBytes, &desc, &tMS,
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
		tLedgerID, _ := uuid.FromBytes(tLedgerBytes)
		lID, _ := uuid.FromBytes(lIDBytes)
		lTxID, _ := uuid.FromBytes(lTxIDBytes)
		lAccID, _ := uuid.FromBytes(lAccIDBytes)
		aID, _ := uuid.FromBytes(aIDBytes)
		aHistID, _ := uuid.FromBytes(aHistIDBytes)

		tx, ok := txMap[tID]
		if !ok {
			var revID *uuid.UUID
			if len(tRevBytes) > 0 {
				parsed, _ := uuid.FromBytes(tRevBytes)
				revID = &parsed
			}
			tx = &Transaction{
				ID:           tID,
				LedgerID:     tLedgerID,
				Ref:          ref.String,
				ExternalRef:  extRef.String,
				LegKind:      legKind.String,
				ReversesTxID: revID,
				Description:  desc.String,
				Time:         time.UnixMilli(tMS).UTC(),
			}
			txMap[tID] = tx
			txOrder = append(txOrder, tID)
		}

		acc := Account{
			ID:        aID,
			LedgerID:  tLedgerID,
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

// Reversal creates a compensating transaction that preserves ref (transfer_id) and sets leg_kind = 'REVERSAL'.
func (s *Store) Reversal(ctx context.Context, ledgerID, txID uuid.UUID, reason string, at time.Time) (Transaction, error) {
	if at.IsZero() {
		at = time.Now().UTC()
	}

	txRows, err := s.db.QueryContext(
		ctx,
		`SELECT t.ref, t.external_ref, l.account_id, l.amount, l.note
		 FROM ldg_transaction t
		 JOIN ldg_transaction_line l ON l.transaction_id = t.id
		 WHERE t.ledger_id = ? AND t.id = ?`,
		ledgerID[:], txID[:],
	)
	if err != nil {
		return Transaction{}, fmt.Errorf("load tx for reversal: %w", err)
	}
	defer txRows.Close()

	var origRef, origExtRef string
	var revLines []TransactionLine
	revID := uuid.New()

	for txRows.Next() {
		var ref, extRef, note, amountStr sql.NullString
		var accBytes []byte
		if err := txRows.Scan(&ref, &extRef, &accBytes, &amountStr, &note); err != nil {
			return Transaction{}, fmt.Errorf("scan reversal line: %w", err)
		}
		amount, err := decimal.NewFromString(amountStr.String)
		if err != nil {
			return Transaction{}, fmt.Errorf("parse amount %q: %w", amountStr.String, err)
		}
		origRef = ref.String
		origExtRef = extRef.String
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
				ID:           revID,
				LedgerID:     ledgerID,
				Ref:          origRef,
				ExternalRef:  origExtRef,
				LegKind:      "REVERSAL",
				ReversesTxID: &txID,
				Time:         at.UTC(),
				Description:  fmt.Sprintf("Reversal of %s: %s", txID.String(), reason),
			},
		})
	}
	if err := txRows.Err(); err != nil {
		return Transaction{}, err
	}
	if len(revLines) == 0 {
		return Transaction{}, fmt.Errorf("transaction %s not found in ledger %s: %w", txID, ledgerID, sql.ErrNoRows)
	}

	created, err := s.AddTransactions(ctx, ledgerID, revLines)
	if err != nil {
		return Transaction{}, err
	}
	return created[0], nil
}
```

## Multi-Ledger Router (`router.go`)

```go
package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	"github.com/google/uuid"
)

// LedgerRouter resolves the backing *Store for a given ledgerID.
type LedgerRouter interface {
	StoreFor(ctx context.Context, ledgerID uuid.UUID) (*Store, error)
	Close() error
}

// SharedDBRouter routes every ledger to a single SQLite Store (default).
type SharedDBRouter struct {
	store *Store
}

func NewSharedDBRouter(store *Store) *SharedDBRouter {
	return &SharedDBRouter{store: store}
}

func (r *SharedDBRouter) StoreFor(_ context.Context, _ uuid.UUID) (*Store, error) {
	return r.store, nil
}

func (r *SharedDBRouter) Close() error {
	return r.store.Close()
}

// FilePerLedgerRouter resolves each ledger to its own SQLite file using a control DB.
type FilePerLedgerRouter struct {
	controlDB *sql.DB
	mu        sync.RWMutex
	stores    map[uuid.UUID]*Store
	openFn    func(ctx context.Context, dbPath string) (*Store, error)
}

func NewFilePerLedgerRouter(
	controlDB *sql.DB,
	openFn func(ctx context.Context, dbPath string) (*Store, error),
) *FilePerLedgerRouter {
	return &FilePerLedgerRouter{
		controlDB: controlDB,
		stores:    make(map[uuid.UUID]*Store),
		openFn:    openFn,
	}
}

func (r *FilePerLedgerRouter) EnsureLedgerExists(ctx context.Context, ledgerID uuid.UUID) (string, error) {
	var dbPath string
	err := r.controlDB.QueryRowContext(
		ctx,
		`SELECT db_path FROM ldg_ledger WHERE id = ?`,
		ledgerID[:],
	).Scan(&dbPath)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("%w: %s", ErrLedgerNotFound, ledgerID)
	}
	if err != nil {
		return "", err
	}
	return dbPath, nil
}

func (r *FilePerLedgerRouter) StoreFor(ctx context.Context, ledgerID uuid.UUID) (*Store, error) {
	r.mu.RLock()
	if st, ok := r.stores[ledgerID]; ok {
		r.mu.RUnlock()
		return st, nil
	}
	r.mu.RUnlock()

	dbPath, err := r.EnsureLedgerExists(ctx, ledgerID)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if st, ok := r.stores[ledgerID]; ok {
		return st, nil
	}
	st, err := r.openFn(ctx, dbPath)
	if err != nil {
		return nil, fmt.Errorf("open ledger db %s: %w", ledgerID, err)
	}
	r.stores[ledgerID] = st
	return st, nil
}

func (r *FilePerLedgerRouter) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	var firstErr error
	for id, st := range r.stores {
		if err := st.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("close ledger %s: %w", id, err)
		}
	}
	return firstErr
}
```

> **Note on future split-DB separation:** SQLite does **not** enforce `FOREIGN KEY` constraints across separate `.db` files even when using `ATTACH DATABASE`. When migrating to `FilePerLedgerRouter`, keep `ldg_ledger` (with `db_path`) and `ldg_cross_ledger_transfer` in a small `control.db`, and store `source_ledger_id` / `target_ledger_id` as plain 16-byte UUID `BLOB`s validated in Go via `EnsureLedgerExists`.

## Usage Sketch

```go
ctx := context.Background()
store, err := OpenOrCreate(ctx, "./ledger.db")
if err != nil {
    panic(err)
}
defer store.Close()

l, err := store.CreateLedger(ctx, "main", "Main Ledger", "USD")
if err != nil {
    panic(err)
}

cash, err := store.GetAccount(ctx, l.ID, "asset")
revenue, err := store.GetAccount(ctx, l.ID, "income")

// Rename an account by appending a new history row linked via prev_hist_id
updatedCash, err := store.UpdateAccount(ctx, l.ID, cash.ID, &cash.HistID, "cash_on_hand", nil, "alice", "clarify account name")
history, err := store.GetAccountHistory(ctx, l.ID, updatedCash.ID)

txID := uuid.New()
transferRef := uuid.NewString()
now := time.Now().UTC()

txs, err := store.AddTransactions(ctx, l.ID, []TransactionLine{
    {ID: uuid.New(), TransactionID: txID, AccountID: updatedCash.ID, Amount: decimal.RequireFromString("100.00"), Note: "debit", Transaction: Transaction{ID: txID, LedgerID: l.ID, Ref: transferRef, ExternalRef: "INV-1", Time: now, Description: "Sale"}},
    {ID: uuid.New(), TransactionID: txID, AccountID: revenue.ID, Amount: decimal.RequireFromString("-100.00"), Note: "credit", Transaction: Transaction{ID: txID, LedgerID: l.ID, Ref: transferRef, ExternalRef: "INV-1", Time: now, Description: "Sale"}},
})
rev, err := store.Reversal(ctx, l.ID, txs[0].ID, "customer refund", now)
```

---

## GraphQL API (`gqlgen`)

A GraphQL layer built with **`gqlgen`** (`github.com/99designs/gqlgen`), using custom scalars for `UUID`, `Decimal` (`shopspring/decimal`), and `Time` so money and IDs never lose precision in JSON.

### 1. `gqlgen.yml`

```yaml
# yaml-language-server: $schema=https://raw.githubusercontent.com/99designs/gqlgen/master/graphql/schema.json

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

autobind: []

models:
  UUID:
    model: github.com/m-rap/ledger-go/graph/scalars.UUID
  Decimal:
    model: github.com/m-rap/ledger-go/graph/scalars.Decimal
  Time:
    model: github.com/m-rap/ledger-go/graph/scalars.Time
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
  ledgerID: UUID!
  name: String!
  parentID: UUID
}

input UpdateAccountInput {
  ledgerID: UUID!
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
  ledgerID: UUID!
  transactionID: UUID!
  reason: String!
  at: Time
}

type Query {
  account(ledgerID: UUID!, name: String!): Account
  accountHistory(ledgerID: UUID!, accountID: UUID!): [AccountHistory!]!
  transactions(ledgerID: UUID!, year: Int, month: Int, accountID: UUID): [Transaction!]!
}

type Mutation {
  addAccount(input: CreateAccountInput!): Account!
  updateAccount(input: UpdateAccountInput!): Account!
  addTransactions(ledgerID: UUID!, lines: [TransactionLineInput!]!): [Transaction!]!
  reverseTransaction(input: ReversalInput!): Transaction!
}
```

### 3. Custom Scalars (`graph/scalars/scalars.go`)

```go
package scalars

import (
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/99designs/gqlgen/graphql"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

type UUID struct{ uuid.UUID }

func (u *UUID) UnmarshalGQL(v any) error {
	s, ok := v.(string)
	if !ok {
		return fmt.Errorf("UUID must be a string, got %T", v)
	}
	parsed, err := uuid.Parse(s)
	if err != nil {
		return err
	}
	u.UUID = parsed
	return nil
}

func (u UUID) MarshalGQL(w io.Writer) {
	_, _ = io.WriteString(w, strconv.Quote(u.String()))
}

type Decimal struct{ decimal.Decimal }

func (d *Decimal) UnmarshalGQL(v any) error {
	s, ok := v.(string)
	if !ok {
		return fmt.Errorf("Decimal must be a string, got %T", v)
	}
	parsed, err := decimal.NewFromString(s)
	if err != nil {
		return err
	}
	d.Decimal = parsed
	return nil
}

func (d Decimal) MarshalGQL(w io.Writer) {
	_, _ = io.WriteString(w, strconv.Quote(d.String()))
}

type Time struct{ time.Time }

func (t *Time) UnmarshalGQL(v any) error {
	s, ok := v.(string)
	if !ok {
		return fmt.Errorf("Time must be an RFC3339 string, got %T", v)
	}
	parsed, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return err
	}
	t.Time = parsed.UTC()
	return nil
}

func (t Time) MarshalGQL(w io.Writer) {
	_, _ = io.WriteString(w, strconv.Quote(t.UTC().Format(time.RFC3339Nano)))
}

// Keep graphql.Marshaler compatibility if referenced directly.
var _ graphql.Marshaler = UUID{}
```

### 4. Resolver Root (`graph/resolver.go`)

```go
package graph

import ledger "github.com/m-rap/ledger-go"

type Resolver struct {
	Router ledger.LedgerRouter
}
```

### 5. Generated Resolver Implementations (`graph/schema.resolvers.go`)

After running `go run github.com/99designs/gqlgen generate`, implement the methods in `graph/schema.resolvers.go`:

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
	"github.com/m-rap/ledger-go/graph/scalars"
)

func toUUIDPtr(id uuid.UUID) *scalars.UUID {
	v := scalars.UUID{UUID: id}
	return &v
}

func toUUIDPtrOrNil(id *uuid.UUID) *scalars.UUID {
	if id == nil {
		return nil
	}
	return toUUIDPtr(*id)
}

func toTimePtr(t time.Time) *scalars.Time {
	v := scalars.Time{Time: t.UTC()}
	return &v
}

// --- Account ---

func (r *accountResolver) ID(ctx context.Context, obj *ledger.Account) (*scalars.UUID, error) {
	return toUUIDPtr(obj.ID), nil
}

func (r *accountResolver) Time(ctx context.Context, obj *ledger.Account) (*scalars.Time, error) {
	return toTimePtr(obj.Time), nil
}

func (r *accountResolver) LatestHistID(ctx context.Context, obj *ledger.Account) (*scalars.UUID, error) {
	return toUUIDPtr(obj.HistID), nil
}

func (r *accountResolver) History(ctx context.Context, obj *ledger.Account) ([]*ledger.AccountHistory, error) {
	store, err := r.Router.StoreFor(ctx, obj.LedgerID)
	if err != nil {
		return nil, err
	}
	rows, err := store.GetAccountHistory(ctx, obj.LedgerID, obj.ID)
	if err != nil {
		return nil, err
	}
	out := make([]*ledger.AccountHistory, len(rows))
	for i := range rows {
		out[i] = &rows[i]
	}
	return out, nil
}

// --- AccountHistory ---

func (r *accountHistoryResolver) ID(ctx context.Context, obj *ledger.AccountHistory) (*scalars.UUID, error) {
	return toUUIDPtr(obj.ID), nil
}

func (r *accountHistoryResolver) AccountID(ctx context.Context, obj *ledger.AccountHistory) (*scalars.UUID, error) {
	return toUUIDPtr(obj.AccountID), nil
}

func (r *accountHistoryResolver) PrevHistID(ctx context.Context, obj *ledger.AccountHistory) (*scalars.UUID, error) {
	return toUUIDPtrOrNil(obj.PrevHistID), nil
}

func (r *accountHistoryResolver) Op(ctx context.Context, obj *ledger.AccountHistory) (string, error) {
	return obj.Action, nil
}

func (r *accountHistoryResolver) ParentID(ctx context.Context, obj *ledger.AccountHistory) (*scalars.UUID, error) {
	return toUUIDPtrOrNil(obj.ParentID), nil
}

func (r *accountHistoryResolver) ChangedAt(ctx context.Context, obj *ledger.AccountHistory) (*scalars.Time, error) {
	return toTimePtr(obj.Time), nil
}

// --- Query ---

func (r *queryResolver) Account(ctx context.Context, ledgerID scalars.UUID, name string) (*ledger.Account, error) {
	store, err := r.Router.StoreFor(ctx, ledgerID.UUID)
	if err != nil {
		return nil, err
	}
	acc, err := store.GetAccount(ctx, ledgerID.UUID, name)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &acc, nil
}

func (r *queryResolver) AccountHistory(ctx context.Context, ledgerID scalars.UUID, accountID scalars.UUID) ([]*ledger.AccountHistory, error) {
	store, err := r.Router.StoreFor(ctx, ledgerID.UUID)
	if err != nil {
		return nil, err
	}
	rows, err := store.GetAccountHistory(ctx, ledgerID.UUID, accountID.UUID)
	if err != nil {
		return nil, err
	}
	out := make([]*ledger.AccountHistory, len(rows))
	for i := range rows {
		out[i] = &rows[i]
	}
	return out, nil
}

func (r *queryResolver) Transactions(ctx context.Context, ledgerID scalars.UUID, year *int, month *int, accountID *scalars.UUID) ([]*ledger.Transaction, error) {
	store, err := r.Router.StoreFor(ctx, ledgerID.UUID)
	if err != nil {
		return nil, err
	}
	var y, m int
	var accID uuid.UUID
	if year != nil {
		y = *year
	}
	if month != nil {
		m = *month
	}
	if accountID != nil {
		accID = accountID.UUID
	}
	txs, err := store.GetTransactions(ctx, ledgerID.UUID, y, m, accID)
	if err != nil {
		return nil, err
	}
	out := make([]*ledger.Transaction, len(txs))
	for i := range txs {
		out[i] = &txs[i]
	}
	return out, nil
}

// --- Mutation ---

func (r *mutationResolver) AddAccount(ctx context.Context, input model.CreateAccountInput) (*ledger.Account, error) {
	store, err := r.Router.StoreFor(ctx, input.LedgerID.UUID)
	if err != nil {
		return nil, err
	}
	acc := ledger.Account{
		ID:       uuid.New(),
		LedgerID: input.LedgerID.UUID,
		Name:     input.Name,
		Time:     time.Now().UTC(),
	}
	if input.ParentID != nil {
		acc.Parent = &ledger.Account{ID: input.ParentID.UUID}
	}
	created, err := store.AddAccount(ctx, input.LedgerID.UUID, acc)
	if err != nil {
		return nil, err
	}
	return &created, nil
}

func (r *mutationResolver) UpdateAccount(ctx context.Context, input model.UpdateAccountInput) (*ledger.Account, error) {
	store, err := r.Router.StoreFor(ctx, input.LedgerID.UUID)
	if err != nil {
		return nil, err
	}
	var parentID *uuid.UUID
	if input.ParentID != nil {
		id := input.ParentID.UUID
		parentID = &id
	}
	expectedPrev := input.PrevHistID.UUID
	updated, err := store.UpdateAccount(ctx, input.LedgerID.UUID, input.AccountID.UUID, &expectedPrev, input.Name, parentID, "graphql", "update via api")
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

func (r *mutationResolver) AddTransactions(ctx context.Context, ledgerID scalars.UUID, lines []*model.TransactionLineInput) ([]*ledger.Transaction, error) {
	store, err := r.Router.StoreFor(ctx, ledgerID.UUID)
	if err != nil {
		return nil, err
	}
	in := make([]ledger.TransactionLine, 0, len(lines))
	for _, l := range lines {
		var txID uuid.UUID
		if l.TransactionID != nil {
			txID = l.TransactionID.UUID
		}
		ts := time.Now().UTC()
		if l.Time != nil {
			ts = l.Time.Time.UTC()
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
			AccountID:     l.AccountID.UUID,
			Amount:        l.Amount.Decimal,
			Note:          note,
			Transaction: ledger.Transaction{
				ID:          txID,
				LedgerID:    ledgerID.UUID,
				Ref:         l.Ref,
				Description: desc,
				Time:        ts,
			},
		})
	}
	txs, err := store.AddTransactions(ctx, ledgerID.UUID, in)
	if err != nil {
		return nil, err
	}
	out := make([]*ledger.Transaction, len(txs))
	for i := range txs {
		out[i] = &txs[i]
	}
	return out, nil
}

func (r *mutationResolver) ReverseTransaction(ctx context.Context, input model.ReversalInput) (*ledger.Transaction, error) {
	store, err := r.Router.StoreFor(ctx, input.LedgerID.UUID)
	if err != nil {
		return nil, err
	}
	at := time.Now().UTC()
	if input.At != nil {
		at = input.At.Time.UTC()
	}
	rev, err := store.Reversal(ctx, input.LedgerID.UUID, input.TransactionID.UUID, input.Reason, at)
	if err != nil {
		return nil, err
	}
	return &rev, nil
}

// --- Transaction & TransactionLine ---

func (r *transactionResolver) ID(ctx context.Context, obj *ledger.Transaction) (*scalars.UUID, error) {
	return toUUIDPtr(obj.ID), nil
}

func (r *transactionResolver) Time(ctx context.Context, obj *ledger.Transaction) (*scalars.Time, error) {
	return toTimePtr(obj.Time), nil
}

func (r *transactionLineResolver) ID(ctx context.Context, obj *ledger.TransactionLine) (*scalars.UUID, error) {
	return toUUIDPtr(obj.ID), nil
}

func (r *transactionLineResolver) TransactionID(ctx context.Context, obj *ledger.TransactionLine) (*scalars.UUID, error) {
	return toUUIDPtr(obj.TransactionID), nil
}

func (r *transactionLineResolver) AccountID(ctx context.Context, obj *ledger.TransactionLine) (*scalars.UUID, error) {
	return toUUIDPtr(obj.AccountID), nil
}

func (r *transactionLineResolver) Amount(ctx context.Context, obj *ledger.TransactionLine) (*scalars.Decimal, error) {
	v := scalars.Decimal{Decimal: obj.Amount}
	return &v, nil
}

func (r *transactionLineResolver) Account(ctx context.Context, obj *ledger.TransactionLine) (*ledger.Account, error) {
	if obj.Account.ID != uuid.Nil {
		acc := obj.Account
		return &acc, nil
	}
	store, err := r.Router.StoreFor(ctx, obj.Transaction.LedgerID)
	if err != nil {
		return nil, err
	}
	acc, err := store.GetAccountByID(ctx, obj.Transaction.LedgerID, obj.AccountID)
	if err != nil {
		return nil, err
	}
	return &acc, nil
}

// --- Resolver factories ---

func (r *Resolver) Account() AccountResolver                 { return &accountResolver{r} }
func (r *Resolver) AccountHistory() AccountHistoryResolver   { return &accountHistoryResolver{r} }
func (r *Resolver) Mutation() MutationResolver               { return &mutationResolver{r} }
func (r *Resolver) Query() QueryResolver                     { return &queryResolver{r} }
func (r *Resolver) Transaction() TransactionResolver         { return &transactionResolver{r} }
func (r *Resolver) TransactionLine() TransactionLineResolver { return &transactionLineResolver{r} }

type (
	accountResolver         struct{ *Resolver }
	accountHistoryResolver  struct{ *Resolver }
	mutationResolver        struct{ *Resolver }
	queryResolver           struct{ *Resolver }
	transactionResolver     struct{ *Resolver }
	transactionLineResolver struct{ *Resolver }
)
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
	router := ledger.NewSharedDBRouter(store)
	defer router.Close()

	srv := handler.NewDefaultServer(graph.NewExecutableSchema(graph.Config{
		Resolvers: &graph.Resolver{Router: router},
	}))

	http.Handle("/", playground.Handler("Ledger GraphQL", "/query"))
	http.Handle("/query", srv)

	log.Println("GraphQL server listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
```

### 7. HTTP Client (`client/client.go`)

```go
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

type Client struct {
	Endpoint   string
	HTTPClient *http.Client
}

func New(endpoint string) *Client {
	return &Client{
		Endpoint:   endpoint,
		HTTPClient: &http.Client{Timeout: 10 * time.Second},
	}
}

type AccountDTO struct {
	ID           string  `json:"id"`
	Name         string  `json:"name"`
	LatestHistID *string `json:"latestHistID,omitempty"`
}

type CreateAccountInput struct {
	LedgerID string  `json:"ledgerID"`
	Name     string  `json:"name"`
	ParentID *string `json:"parentID,omitempty"`
}

type gqlRequest struct {
	Query     string         `json:"query"`
	Variables map[string]any `json:"variables,omitempty"`
}

type gqlResponse[T any] struct {
	Data   T `json:"data"`
	Errors []struct {
		Message string `json:"message"`
	} `json:"errors"`
}

func (c *Client) do(ctx context.Context, query string, vars map[string]any, out any) error {
	payload, err := json.Marshal(gqlRequest{Query: query, Variables: vars})
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("graphql http status %d", resp.StatusCode)
	}

	var decoded gqlResponse[json.RawMessage]
	if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil {
		return err
	}
	if len(decoded.Errors) > 0 {
		return fmt.Errorf("graphql error: %s", decoded.Errors[0].Message)
	}
	if out != nil && len(decoded.Data) > 0 {
		return json.Unmarshal(decoded.Data, out)
	}
	return nil
}

func (c *Client) AddAccount(ctx context.Context, input CreateAccountInput) (*AccountDTO, error) {
	const q = `
		mutation($input: CreateAccountInput!) {
			addAccount(input: $input) {
				id
				name
				latestHistID
			}
		}
	`
	var data struct {
		AddAccount *AccountDTO `json:"addAccount"`
	}
	if err := c.do(ctx, q, map[string]any{"input": input}, &data); err != nil {
		return nil, err
	}
	return data.AddAccount, nil
}

func (c *Client) GetAccount(ctx context.Context, ledgerID, name string) (*AccountDTO, error) {
	const q = `
		query($ledgerID: UUID!, $name: String!) {
			account(ledgerID: $ledgerID, name: $name) {
				id
				name
				latestHistID
			}
		}
	`
	var data struct {
		Account *AccountDTO `json:"account"`
	}
	if err := c.do(ctx, q, map[string]any{"ledgerID": ledgerID, "name": name}, &data); err != nil {
		return nil, err
	}
	return data.Account, nil
}
```

### 8. HTTP Client CMD (`cmd/client/main.go`)

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/m-rap/ledger-go/client"
)

func main() {
	ctx := context.Background()
	defer ctx.Done()

	c := client.New("http://localhost:8080/query")

	ledgerID := "<your-ledger-uuid>"
	created, err := c.AddAccount(ctx, client.CreateAccountInput{
		LedgerID: ledgerID,
		Name:     "Assets:Cash",
	})
	if err != nil {
		log.Fatalf("add account: %v", err)
	}

	fetched, err := c.GetAccount(ctx, ledgerID, created.Name)
	if err != nil {
		log.Fatalf("get account: %v", err)
	}

	fmt.Printf("fetched %s %s\n", fetched.ID, fetched.Name)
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