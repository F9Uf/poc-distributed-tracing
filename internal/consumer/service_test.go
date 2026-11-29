package consumer_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/F9Uf/poc-distributed-tracing/internal/consumer"
)

// fakeRepo is a fake OrderRepository recording what was saved.
type fakeRepo struct {
	saved []consumer.Record
	err   error
}

var testTracer = noop.NewTracerProvider().Tracer("test")

func (f *fakeRepo) Save(_ context.Context, r consumer.Record) error {
	if f.err != nil {
		return f.err
	}
	f.saved = append(f.saved, r)
	return nil
}

var occurred = time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)

func createdEvent() consumer.Event {
	return consumer.Event{
		EventID:    "11111111-1111-1111-1111-111111111111",
		Type:       "order.created",
		OrderID:    "22222222-2222-2222-2222-222222222222",
		CustomerID: "cust-1",
		ItemSKU:    "SKU-001",
		Quantity:   2,
		Amount:     99.5,
		OccurredAt: occurred,
		Payload:    []byte(`{"event_type":"order.created"}`),
		TraceID:    "4bf92f3577b34da6a3ce4e1c4d3e3c1a",
	}
}

func TestOrderCreatedIsPersistedAsConfirmedOrderWithItsEvent(t *testing.T) {
	repo := &fakeRepo{}
	svc := consumer.NewService(repo, testTracer)

	if err := svc.HandleOrderEvent(context.Background(), createdEvent()); err != nil {
		t.Fatalf("HandleOrderEvent: %v", err)
	}

	if len(repo.saved) != 1 {
		t.Fatalf("saved %d records, want 1", len(repo.saved))
	}
	got := repo.saved[0]
	wantOrder := consumer.Order{
		ID: "22222222-2222-2222-2222-222222222222", CustomerID: "cust-1", ItemSKU: "SKU-001",
		Quantity: 2, Amount: 99.5, Status: "CONFIRMED", TraceID: "4bf92f3577b34da6a3ce4e1c4d3e3c1a",
	}
	if got.Order != wantOrder {
		t.Errorf("order = %+v, want %+v", got.Order, wantOrder)
	}
	if got.Event.ID != "11111111-1111-1111-1111-111111111111" || got.Event.OrderID != wantOrder.ID ||
		got.Event.Type != "order.created" || got.Event.TraceID != wantOrder.TraceID ||
		string(got.Event.Payload) != `{"event_type":"order.created"}` {
		t.Errorf("event = %+v", got.Event)
	}
}

func TestOrderFailedIsPersistedAsFailedOrder(t *testing.T) {
	repo := &fakeRepo{}
	svc := consumer.NewService(repo, testTracer)
	e := createdEvent()
	e.Type = "order.failed"
	e.Reason = "out_of_stock"

	if err := svc.HandleOrderEvent(context.Background(), e); err != nil {
		t.Fatalf("HandleOrderEvent: %v", err)
	}

	if len(repo.saved) != 1 {
		t.Fatalf("saved %d records, want 1", len(repo.saved))
	}
	if got := repo.saved[0]; got.Order.Status != "FAILED" || got.Event.Type != "order.failed" {
		t.Errorf("status = %q, event type = %q; want FAILED, order.failed", got.Order.Status, got.Event.Type)
	}
}

func TestUnknownOrIncompleteEventIsRejectedAsInvalidWithoutSaving(t *testing.T) {
	cases := map[string]func(*consumer.Event){
		"unknown type":     func(e *consumer.Event) { e.Type = "order.shipped" },
		"missing order id": func(e *consumer.Event) { e.OrderID = "" },
		"missing event id": func(e *consumer.Event) { e.EventID = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			repo := &fakeRepo{}
			e := createdEvent()
			mutate(&e)

			err := consumer.NewService(repo, testTracer).HandleOrderEvent(context.Background(), e)
			if !errors.Is(err, consumer.ErrInvalidEvent) {
				t.Fatalf("err = %v, want ErrInvalidEvent", err)
			}
			if len(repo.saved) != 0 {
				t.Errorf("saved %d records, want 0", len(repo.saved))
			}
		})
	}
}

func TestRepositoryFailureIsReturned(t *testing.T) {
	boom := errors.New("check constraint violated")
	err := consumer.NewService(&fakeRepo{err: boom}, testTracer).HandleOrderEvent(context.Background(), createdEvent())
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want it to wrap %v", err, boom)
	}
}

func TestOnlyInvalidAndRejectedEventsArePermanentFailures(t *testing.T) {
	cases := map[error]bool{
		fmt.Errorf("wrap: %w", consumer.ErrInvalidEvent): true,
		fmt.Errorf("wrap: %w", consumer.ErrRejected):     true,
		errors.New("connection reset"):                   false,
	}
	for err, want := range cases {
		if got := consumer.IsPermanent(err); got != want {
			t.Errorf("IsPermanent(%v) = %v, want %v", err, got, want)
		}
	}
}

func TestHandleOrderEventRecordsServiceSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	boom := errors.New("db down")

	_ = consumer.NewService(&fakeRepo{err: boom}, tp.Tracer("test")).HandleOrderEvent(context.Background(), createdEvent())

	spans := rec.Ended()
	if len(spans) != 1 || spans[0].Name() != "handle order event" {
		t.Fatalf("spans = %v, want one \"handle order event\"", spans)
	}
	if spans[0].Status().Code != codes.Error {
		t.Errorf("status = %v, want Error", spans[0].Status().Code)
	}
}
