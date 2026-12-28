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
