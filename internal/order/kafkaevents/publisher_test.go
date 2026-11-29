package kafkaevents_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
	"github.com/F9Uf/poc-distributed-tracing/internal/order/kafkaevents"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging/memory"
)

func TestPublishOrderEventSendsJSONKeyedByOrderID(t *testing.T) {
	broker := memory.NewBroker()
	pub := kafkaevents.New(broker, "order.events")

	err := pub.PublishOrderEvent(context.Background(), order.Event{
		EventID: "ev-1", Type: "order.failed", OrderID: "ord-1", CustomerID: "cust-1",
		ItemSKU: "SKU-RARE", Quantity: 2, Amount: 99.5, Reason: "out_of_stock",
		OccurredAt: time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("PublishOrderEvent: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var got messaging.Message
	_ = broker.Subscribe(ctx, "order.events", func(_ context.Context, m messaging.Message) error {
		got = m
		cancel()
		return nil
	})

	if got.Key != "ord-1" {
		t.Errorf("key = %q, want ord-1", got.Key)
	}
	var body map[string]any
	if err := json.Unmarshal(got.Value, &body); err != nil {
		t.Fatalf("value is not JSON: %v (%s)", err, got.Value)
	}
	want := map[string]any{
		"event_id": "ev-1", "event_type": "order.failed", "order_id": "ord-1", "customer_id": "cust-1",
		"item_sku": "SKU-RARE", "quantity": 2.0, "amount": 99.5, "reason": "out_of_stock",
		"occurred_at": "2026-11-27T10:00:00Z",
	}
	for k, v := range want {
		if body[k] != v {
			t.Errorf("%s = %v, want %v", k, body[k], v)
		}
	}
	if len(body) != len(want) {
		t.Errorf("body has fields %v, want exactly %v", body, want)
	}
}

func TestPublishOrderEventSpanParentsProducerSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	traced := messaging.NewTracingPublisher(memory.NewBroker(), messaging.WithTracerProvider(tp))
	pub := kafkaevents.New(traced, "order.events", kafkaevents.WithTracerProvider(tp))

	if err := pub.PublishOrderEvent(context.Background(), order.Event{EventID: "ev-1", OrderID: "ord-1", Type: "order.created"}); err != nil {
		t.Fatalf("PublishOrderEvent: %v", err)
	}

	var adapter, producer sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		switch s.Name() {
		case "kafkaevents.PublishOrderEvent":
			adapter = s
		case "send order.events":
			producer = s
		}
	}
	if adapter == nil || producer == nil {
		t.Fatalf("spans = %v, want kafkaevents.PublishOrderEvent and send order.events", rec.Ended())
	}
	if producer.Parent().SpanID() != adapter.SpanContext().SpanID() {
		t.Error("send order.events is not a child of kafkaevents.PublishOrderEvent")
	}
}
