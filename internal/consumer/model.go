// Package consumer is the order-consumer domain: recording order events
// published by order-service. It knows nothing about Kafka, SQL or OpenTelemetry.
package consumer

import "time"

// Status is the persisted state of an order.
type Status string

const (
	StatusConfirmed Status = "CONFIRMED"
	StatusFailed    Status = "FAILED"
)

// Event types consumed from order-service.
const (
	EventCreated = "order.created"
	EventFailed  = "order.failed"
)

// Event is one consumed order event. Payload is the raw message body and
// TraceID the trace the event was processed in; both are stored for
// correlation.
type Event struct {
	EventID    string
	Type       string
	OrderID    string
	CustomerID string
	ItemSKU    string
	Quantity   int
	Amount     float64
	Reason     string
	OccurredAt time.Time
	Payload    []byte
	TraceID    string
}

// Order is a row of the orders table.
type Order struct {
	ID         string
	CustomerID string
	ItemSKU    string
	Quantity   int
	Amount     float64
	Status     Status
	TraceID    string
}

// OrderEvent is a row of the order_events table.
type OrderEvent struct {
	ID         string
	OrderID    string
	Type       string
	Payload    []byte
	TraceID    string
}

// Record is what gets persisted for one event: the order's current state and
// the event itself, saved atomically.
type Record struct {
	Order Order
	Event OrderEvent
}
