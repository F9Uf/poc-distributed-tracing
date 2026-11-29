// Package kafkaevents is the driven adapter publishing order events as JSON
// over a messaging.Publisher. Trace context travels in headers (added by the
// tracing decorator), never in the payload.
package kafkaevents

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging"
)

// Publisher implements order.EventPublisherPort.
type Publisher struct {
	pub   messaging.Publisher
	topic string
}

var _ order.EventPublisherPort = (*Publisher)(nil)

// New returns a Publisher sending to topic.
func New(pub messaging.Publisher, topic string) *Publisher {
	return &Publisher{pub: pub, topic: topic}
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
func (p *Publisher) PublishOrderEvent(ctx context.Context, e order.Event) error {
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
