package savingstracker2

// import (
// 	"context"
// 	"database/sql"
// 	"fmt"
// 	"time"

// 	"github.com/google/uuid"
// )

// // CREATE TABLE IF NOT EXISTS transaction (
// //
// //	    id BLOB PRIMARY KEY,
// //		ref TEXT NOT NULL,
// //	    description TEXT,
// //	    datetime_ms INTEGER NOT NULL,
// //	    year INTEGER NOT NULL,
// //	    month INTEGER NOT NULL
// //
// // );
// type Transaction struct {
// 	ID          uuid.UUID
// 	Ref         string
// 	Time        time.Time
// 	Description string
// }

// // CREATE TABLE IF NOT EXISTS account (
// //
// //	    id BLOB PRIMARY KEY,
// //	    name TEXT,
// //	    parent_id BLOB,
// //		datetime_ms INTEGER NOT NULL
// //
// // );
// type Account struct {
// 	Parent *Account
// 	ID     uuid.UUID
// 	Name   string
// 	Time   time.Time
// }

// // CREATE TABLE IF NOT EXISTS transaction_line (
// //
// //		id BLOB PRIMARY KEY,
// //	    transaction_id BLOB NOT NULL,
// //	    account_id BLOB NOT NULL,
// //	    note TEXT,
// //	    FOREIGN KEY (transaction_id) REFERENCES transaction(id) ON DELETE CASCADE,
// //
// // );
// type TransactionLine struct {
// 	Transaction
// 	Account
// 	ID            uuid.UUID
// 	TransactionID uuid.UUID
// }

// type TimeUpdateMode int

// const (
// 	// TimeKeepStrict requires every tx.Time to be non-zero.
// 	TimeKeepStrict TimeUpdateMode = iota
// 	// TimeFillMissing sets tx.Time only when tx.Time.IsZero().
// 	TimeFillMissing
// 	// TimeOverwrite replaces every tx.Time with the resolved timestamp.
// 	TimeOverwrite
// )

// type AddOptions struct {
// 	// GenerateMissingID populates ID when tx.ID == uuid.Nil.
// 	GenerateMissingID bool
// 	// OverwriteID replaces every tx.ID with a newly generated UUID.
// 	OverwriteID bool
// 	// NewUUID overrides uuid.NewRandom (useful for uuid.NewV7 or deterministic tests).
// 	NewUUID func() (uuid.UUID, error)

// 	// TimeMode controls whether caller timestamps are kept, filled when zero, or overwritten.
// 	TimeMode TimeUpdateMode
// 	// Time overrides the timestamp used by TimeFillMissing / TimeOverwrite.
// 	// If zero, Now() (or time.Now().UTC()) is captured once for the batch.
// 	Time time.Time
// 	// Now overrides time.Now for deterministic tests or custom clocks.
// 	Now func() time.Time
// }

// func AddAccountsByName(db *sql.DB, opts AddOptions, names ...string) ([]Account, error) {
// 	newUUID := opts.NewUUID
// 	if newUUID == nil {
// 		newUUID = uuid.NewV7
// 	}

// 	nowFn := opts.Now
// 	if nowFn == nil {
// 		nowFn = time.Now
// 	}

// 	tx, err := db.Begin()
// 	if err != nil {
// 		return nil, err
// 	}
// 	defer tx.Rollback()

// 	accs := []Account{}
// 	timeBatch := nowFn()
// 	for _, name := range names {
// 		tmpUuid, err := newUUID()
// 		if err != nil {
// 			return accs, err
// 		}
// 		accs = append(accs, Account{
// 			Parent: nil,
// 			ID:     tmpUuid,
// 			Name:   name,
// 			Time:   timeBatch,
// 		})
// 	}
// 	for _, acc := range accs {
// 		_, err = db.Exec("INSERT INTO account (id, name) VALUES (?, ?)", acc.ID, acc.Name)
// 		if err != nil {
// 			return accs, err
// 		}
// 	}
// 	err = tx.Commit()
// 	return accs, err
// }

// // AddTransactions inserts one or more transactions atomically in SQLite
// // and returns a slice containing the persisted transactions (with any generated IDs and updated times).
// func AddTransactions(ctx context.Context, db *sql.DB, txs []Transaction, opts AddOptions) ([]Transaction, error) {
// 	if len(txs) == 0 {
// 		return []Transaction{}, nil
// 	}

// 	newUUID := opts.NewUUID
// 	if newUUID == nil {
// 		newUUID = uuid.NewV7
// 	}

// 	nowFn := opts.Now
// 	if nowFn == nil {
// 		nowFn = time.Now
// 	}

// 	batchTime := opts.Time
// 	if batchTime.IsZero() && opts.TimeMode != TimeKeepStrict {
// 		batchTime = nowFn().UTC()
// 	} else if !batchTime.IsZero() {
// 		batchTime = batchTime.UTC()
// 	}

// 	// Pre-populate IDs and timestamps in a copy so validation/generation errors fail before opening a DB tx.
// 	inserted := make([]Transaction, len(txs))
// 	for i, tx := range txs {
// 		id := tx.ID
// 		if opts.OverwriteID || (opts.GenerateMissingID && id == uuid.Nil) {
// 			generated, err := newUUID()
// 			if err != nil {
// 				return nil, fmt.Errorf("generate uuid for transaction[%d]: %w", i, err)
// 			}
// 			id = generated
// 		} else if id == uuid.Nil {
// 			return nil, fmt.Errorf("transaction[%d] (ref=%s): missing id", i, tx.Ref)
// 		}

// 		ts := tx.Time
// 		switch opts.TimeMode {
// 		case TimeKeepStrict:
// 			if ts.IsZero() {
// 				return nil, fmt.Errorf("transaction[%d] (ref=%s): missing time", i, tx.Ref)
// 			}
// 			ts = ts.UTC()
// 		case TimeFillMissing:
// 			if ts.IsZero() {
// 				ts = batchTime
// 			} else {
// 				ts = ts.UTC()
// 			}
// 		case TimeOverwrite:
// 			ts = batchTime
// 		default:
// 			return nil, fmt.Errorf("invalid time mode: %d", opts.TimeMode)
// 		}

// 		tx.ID = id
// 		tx.Time = ts
// 		inserted[i] = tx
// 	}

// 	sqlTx, err := db.BeginTx(ctx, nil)
// 	if err != nil {
// 		return nil, fmt.Errorf("begin tx: %w", err)
// 	}
// 	defer sqlTx.Rollback() // no-op after Commit

// 	const query = `
// 		INSERT INTO transaction (id, ref, description, datetime_ms, year, month)
// 		VALUES (?, ?, ?, ?, ?, ?)
// 	`

// 	stmt, err := sqlTx.PrepareContext(ctx, query)
// 	if err != nil {
// 		return nil, fmt.Errorf("prepare insert: %w", err)
// 	}
// 	defer stmt.Close()

// 	for i, tx := range inserted {
// 		utcTime := tx.Time.UTC()

// 		var desc sql.NullString
// 		if tx.Description != "" {
// 			desc = sql.NullString{String: tx.Description, Valid: true}
// 		}

// 		datetimeMs := utcTime.UnixMilli()
// 		year := utcTime.Year()
// 		month := int(utcTime.Month())

// 		if _, err := stmt.ExecContext(ctx, tx.ID[:], tx.Ref, desc, datetimeMs, year, month); err != nil {
// 			return nil, fmt.Errorf("insert transaction[%d] (ref=%s): %w", i, tx.Ref, err)
// 		}
// 	}

// 	if err := sqlTx.Commit(); err != nil {
// 		return nil, fmt.Errorf("commit tx: %w", err)
// 	}

// 	return inserted, nil
// }
