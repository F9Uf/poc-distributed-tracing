package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/F9Uf/poc-distributed-tracing/internal/consumer"
)

func TestIntegrityViolationsAreRejectedAndOtherErrorsAreNot(t *testing.T) {
	cases := []struct {
		err      error
		rejected bool
	}{
		{&pgconn.PgError{Code: "23514", ConstraintName: "orders_customer_not_poison"}, true}, // check_violation
		{&pgconn.PgError{Code: "23503"}, true},                                               // foreign_key_violation
		{&pgconn.PgError{Code: "40001"}, false},                                              // serialization_failure
		{&pgconn.PgError{Code: "57P01"}, false},                                              // admin_shutdown
		{errors.New("dial tcp: connection refused"), false},
	}
	for _, c := range cases {
		err := classify(fmt.Errorf("upsert order: %w", c.err))
		if got := errors.Is(err, consumer.ErrRejected); got != c.rejected {
			t.Errorf("classify(%v): rejected = %v, want %v", c.err, got, c.rejected)
		}
		if !errors.Is(err, c.err) {
			t.Errorf("classify(%v) lost the cause: %v", c.err, err)
		}
	}
	if classify(nil) != nil {
		t.Error("classify(nil) != nil")
	}
}
