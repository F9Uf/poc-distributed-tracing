package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/consumer"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging"
)

// eventJSON is the order event wire format published by order-service.
type eventJSON struct {
	EventID    string    `json:"event_id"`
	EventType  string    `json:"event_type"`
	OrderID    string    `json:"order_id"`
	CustomerID string    `json:"customer_id"`
	ItemSKU    string    `json:"item_sku"`
	Quantity   int       `json:"quantity"`
	Amount     float64   `json:"amount"`
	Reason     string    `json:"reason"`
	OccurredAt time.Time `json:"occurred_at"`
}

// newHandler is the Kafka driving adapter: it decodes an order event and
// hands it to the service. It runs inside the CONSUMER span opened by the
// tracing Subscriber, so the current trace ID is the producer's trace ID.
// main wraps it in messaging.NewRetryHandler, so each call is one attempt.
func newHandler(svc *consumer.Service) messaging.Handler {
	return func(ctx context.Context, msg messaging.Message) error {
		err := handle(ctx, svc, msg)
		if err != nil {
			slog.ErrorContext(ctx, "order event attempt failed", "topic", msg.Topic, "key", msg.Key, "error", err)
			return err
		}
		slog.InfoContext(ctx, "order event persisted", "topic", msg.Topic, "key", msg.Key)
		return nil
	}
}

func handle(ctx context.Context, svc *consumer.Service, msg messaging.Message) error {
	var e eventJSON
	if err := json.Unmarshal(msg.Value, &e); err != nil {
		return fmt.Errorf("%w: decode: %v", consumer.ErrInvalidEvent, err)
	}
	return svc.HandleOrderEvent(ctx, consumer.Event{
		EventID: e.EventID, Type: e.EventType, OrderID: e.OrderID, CustomerID: e.CustomerID,
		ItemSKU: e.ItemSKU, Quantity: e.Quantity, Amount: e.Amount, Reason: e.Reason,
		OccurredAt: e.OccurredAt, Payload: msg.Value,
		TraceID: traceID(ctx),
	})
}

func traceID(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.HasTraceID() {
		return ""
	}
	return sc.TraceID().String()
}
