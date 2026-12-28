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
	rows, err := r.Store.GetAccountHistory(ctx, obj.ID)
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

func (r *queryResolver) Account(ctx context.Context, name string) (*ledger.Account, error) {
	acc, err := r.Store.GetAccount(ctx, name)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &acc, nil
}

func (r *queryResolver) AccountHistory(ctx context.Context, accountID scalars.UUID) ([]*ledger.AccountHistory, error) {
	rows, err := r.Store.GetAccountHistory(ctx, accountID.UUID)
	if err != nil {
		return nil, err
	}
	out := make([]*ledger.AccountHistory, len(rows))
	for i := range rows {
		out[i] = &rows[i]
	}
	return out, nil
}

func (r *queryResolver) Transactions(ctx context.Context, year *int, month *int, accountID *scalars.UUID) ([]*ledger.Transaction, error) {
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
	txs, err := r.Store.GetTransactions(ctx, y, m, accID)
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
	acc := ledger.Account{
		ID:   uuid.New(),
		Name: input.Name,
		Time: time.Now().UTC(),
	}
	if input.ParentID != nil {
		acc.Parent = &ledger.Account{ID: input.ParentID.UUID}
	}
	created, err := r.Store.AddAccount(ctx, acc)
	if err != nil {
		return nil, err
	}
	return &created, nil
}

func (r *mutationResolver) UpdateAccount(ctx context.Context, input model.UpdateAccountInput) (*ledger.Account, error) {
	var parentID *uuid.UUID
	if input.ParentID != nil {
		id := input.ParentID.UUID
		parentID = &id
	}
	updated, err := r.Store.UpdateAccount(ctx, input.AccountID.UUID, input.Name, parentID, "graphql", "update via api")
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

func (r *mutationResolver) AddTransactions(ctx context.Context, lines []*model.TransactionLineInput) ([]*ledger.Transaction, error) {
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
				Ref:         l.Ref,
				Description: desc,
				Time:        ts,
			},
		})
	}
	txs, err := r.Store.AddTransactions(ctx, in)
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
	at := time.Now().UTC()
	if input.At != nil {
		at = input.At.Time.UTC()
	}
	rev, err := r.Store.Reversal(ctx, input.TransactionID.UUID, input.Reason, at)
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
	acc, err := r.Store.GetAccountByID(ctx, obj.AccountID)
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
