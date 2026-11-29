package main

import (
	"context"
	"errors"
	"testing"

	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/F9Uf/poc-distributed-tracing/internal/consumer"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging"
)

type fakeRepo struct{ saved []consumer.Record }

var testTracer = noop.NewTracerProvider().Tracer("test")

func (f *fakeRepo) Save(_ context.Context, r consumer.Record) error {
	f.saved = append(f.saved, r)
	return nil
}

// ctxInTrace returns a context carrying a span context of the given trace,
// as the tracing Subscriber decorator provides.
func ctxInTrace(t *testing.T, traceHex string) context.Context {
	t.Helper()
	tid, err := trace.TraceIDFromHex(traceHex)
	if err != nil {
		t.Fatal(err)
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: tid, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled,
	})
	return trace.ContextWithSpanContext(context.Background(), sc)
}

const createdJSON = `{"event_id":"11111111-1111-1111-1111-111111111111","event_type":"order.created",` +
	`"order_id":"22222222-2222-2222-2222-222222222222","customer_id":"cust-1","item_sku":"SKU-001",` +
	`"quantity":2,"amount":99.5,"reason":"","occurred_at":"2026-11-27T10:00:00Z"}`

func TestHandlerPersistsDecodedEventWithCurrentTraceID(t *testing.T) {
	repo := &fakeRepo{}
	h := newHandler(consumer.NewService(repo, testTracer))
	ctx := ctxInTrace(t, "4bf92f3577b34da6a3ce4e1c4d3e3c1a")

	err := h(ctx, messaging.Message{Topic: "order.events", Key: "22222222-2222-2222-2222-222222222222", Value: []byte(createdJSON)})
	if err != nil {
		t.Fatalf("handler: %v", err)
	}

	if len(repo.saved) != 1 {
		t.Fatalf("saved %d records, want 1", len(repo.saved))
	}
	got := repo.saved[0]
	wantOrder := consumer.Order{
		ID: "22222222-2222-2222-2222-222222222222", CustomerID: "cust-1", ItemSKU: "SKU-001",
		Quantity: 2, Amount: 99.5, Status: consumer.StatusConfirmed, TraceID: "4bf92f3577b34da6a3ce4e1c4d3e3c1a",
	}
	if got.Order != wantOrder {
		t.Errorf("order = %+v, want %+v", got.Order, wantOrder)
	}
	if got.Event.ID != "11111111-1111-1111-1111-111111111111" || string(got.Event.Payload) != createdJSON {
		t.Errorf("event = %+v", got.Event)
	}
}

func TestHandlerRejectsMalformedPayloadAsInvalid(t *testing.T) {
	repo := &fakeRepo{}
	h := newHandler(consumer.NewService(repo, testTracer))

	err := h(context.Background(), messaging.Message{Topic: "order.events", Value: []byte("not json")})
	if !errors.Is(err, consumer.ErrInvalidEvent) {
		t.Fatalf("err = %v, want ErrInvalidEvent", err)
	}
	if len(repo.saved) != 0 {
		t.Errorf("saved %d records, want 0", len(repo.saved))
	}
}
