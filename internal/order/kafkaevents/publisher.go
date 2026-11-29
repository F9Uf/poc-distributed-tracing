// Package kafkaevents is the driven adapter publishing order events as JSON
// over a messaging.Publisher. Trace context travels in headers (added by the
// tracing decorator), never in the payload. Each publish runs in an adapter
// span ("kafkaevents.PublishOrderEvent") that parents the PRODUCER span.
package kafkaevents

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/tracing"
)

const instrumentationName = tracing.ModulePath + "internal/order/kafkaevents"

// Publisher implements order.EventPublisherPort.
type Publisher struct {
	pub    messaging.Publisher
	topic  string
	tracer trace.Tracer
}

var _ order.EventPublisherPort = (*Publisher)(nil)

// Option configures a Publisher.
type Option func(*Publisher)

// WithTracerProvider overrides the global tracer provider (tests).
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(p *Publisher) { p.tracer = tracing.Tracer(tp, instrumentationName) }
}

// New returns a Publisher sending to topic.
func New(pub messaging.Publisher, topic string, opts ...Option) *Publisher {
	p := &Publisher{pub: pub, topic: topic, tracer: tracing.Tracer(nil, instrumentationName)}
	for _, o := range opts {
		o(p)
	}
	return p
}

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

// PublishOrderEvent sends e keyed by its order ID, so events of one order stay
// ordered on one partition.
func (p *Publisher) PublishOrderEvent(ctx context.Context, e order.Event) (err error) {
	ctx, span := p.tracer.Start(ctx, "kafkaevents.PublishOrderEvent", trace.WithAttributes(
		attribute.String("order.id", e.OrderID), attribute.String("event.id", e.EventID),
		attribute.String("event.type", e.Type)))
	defer func() { tracing.End(span, err) }()
	value, err := json.Marshal(eventJSON{
		EventID: e.EventID, EventType: e.Type, OrderID: e.OrderID, CustomerID: e.CustomerID,
		ItemSKU: e.ItemSKU, Quantity: e.Quantity, Amount: e.Amount, Reason: e.Reason, OccurredAt: e.OccurredAt,
	})
	if err != nil {
		return fmt.Errorf("encode order event: %w", err)
	}
	if err := p.pub.Publish(ctx, messaging.Message{Topic: p.topic, Key: e.OrderID, Value: value}); err != nil {
		return fmt.Errorf("publish order event: %w", err)
	}
	return nil
}
