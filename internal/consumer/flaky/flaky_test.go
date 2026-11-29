package flaky_test

import (
	"context"
	"testing"

	"github.com/F9Uf/poc-distributed-tracing/internal/consumer"
	"github.com/F9Uf/poc-distributed-tracing/internal/consumer/flaky"
)

type fakeRepo struct{ saved []consumer.Record }

func (f *fakeRepo) Save(_ context.Context, r consumer.Record) error {
	f.saved = append(f.saved, r)
	return nil
}

func record(customer, eventID string) consumer.Record {
	return consumer.Record{
		Order: consumer.Order{ID: "o-" + eventID, CustomerID: customer},
		Event: consumer.OrderEvent{ID: eventID},
	}
}

func TestFlakyCustomerFailsTransientlyTwiceThenSaves(t *testing.T) {
	next := &fakeRepo{}
	repo := flaky.New(next, "cust-flaky", 2)
	ctx := context.Background()

	for attempt := 1; attempt <= 2; attempt++ {
		err := repo.Save(ctx, record("cust-flaky", "e1"))
		if err == nil || consumer.IsPermanent(err) {
			t.Fatalf("attempt %d: err = %v, want a transient error", attempt, err)
		}
	}
	if len(next.saved) != 0 {
		t.Fatalf("saved %d records before attempt 3", len(next.saved))
	}
	if err := repo.Save(ctx, record("cust-flaky", "e1")); err != nil {
		t.Fatalf("attempt 3: %v", err)
	}
	if len(next.saved) != 1 {
		t.Fatalf("saved %d records, want 1", len(next.saved))
	}

	// Attempts are counted per event: a new flaky event fails again.
	if err := repo.Save(ctx, record("cust-flaky", "e2")); err == nil {
		t.Error("first attempt of a new flaky event succeeded")
	}
}

func TestOtherCustomersPassStraightThrough(t *testing.T) {
	next := &fakeRepo{}
	if err := flaky.New(next, "cust-flaky", 2).Save(context.Background(), record("cust-1", "e1")); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if len(next.saved) != 1 {
		t.Fatalf("saved %d records, want 1", len(next.saved))
	}
}
