package graph

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/m-rap/savingstracker2-go"

	"github.com/google/uuid"
)

type Resolver struct {
	Store *savingstracker2.Store
}

// Queries

func (r *queryResolver) Account(ctx context.Context, name string) (*savingstracker2.Account, error) {
	acc, err := r.Store.GetAccount(ctx, name)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &acc, nil
}

func (r *queryResolver) AccountHistory(ctx context.Context, accountID uuid.UUID) ([]savingstracker2.AccountHistory, error) {
	return r.Store.GetAccountHistory(ctx, accountID)
}

func (r *queryResolver) Transactions(ctx context.Context, year *int, month *int, accountID *uuid.UUID) ([]savingstracker2.Transaction, error) {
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

func (r *mutationResolver) AddAccount(ctx context.Context, input CreateAccountInput) (*savingstracker2.Account, error) {
	acc := savingstracker2.Account{
		ID:   uuid.New(),
		Name: input.Name,
		Time: time.Now().UTC(),
	}
	if input.ParentID != nil {
		acc.Parent = &savingstracker2.Account{ID: *input.ParentID}
	}
	created, err := r.Store.AddAccount(ctx, acc)
	if err != nil {
		return nil, err
	}
	return &created, nil
}

func (r *mutationResolver) UpdateAccount(ctx context.Context, input UpdateAccountInput) (*savingstracker2.Account, error) {
	updated, err := r.Store.UpdateAccount(ctx, input.AccountID, input.Name, input.ParentID, "graphql", "update via api")
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

func (r *mutationResolver) AddTransactions(ctx context.Context, lines []*TransactionLineInput) ([]savingstracker2.Transaction, error) {
	in := make([]savingstracker2.TransactionLine, 0, len(lines))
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
		in = append(in, savingstracker2.TransactionLine{
			ID:            uuid.New(),
			TransactionID: txID,
			AccountID:     l.AccountID,
			Amount:        l.Amount,
			Note:          note,
			Transaction: savingstracker2.Transaction{
				ID:          txID,
				Ref:         l.Ref,
				Description: desc,
				Time:        ts,
			},
		})
	}
	return r.Store.AddTransactions(ctx, in)
}

func (r *mutationResolver) ReverseTransaction(ctx context.Context, input ReversalInput) (*savingstracker2.Transaction, error) {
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
func (r *accountResolver) History(ctx context.Context, obj *savingstracker2.Account) ([]savingstracker2.AccountHistory, error) {
	return r.Store.GetAccountHistory(ctx, obj.ID)
}
