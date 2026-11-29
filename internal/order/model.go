// Package order is the order domain: placing an order (the checkout flow).
// It knows nothing about HTTP, Kafka or OpenTelemetry transport details.
package order

import "time"

// Status is the outcome of placing an order.
type Status string

const (
	StatusConfirmed Status = "CONFIRMED"
)

// PlaceOrderRequest is what a customer asks for.
type PlaceOrderRequest struct {
	CustomerID string
	ItemSKU    string
	Quantity   int
	Amount     float64
}

// Order is a placed order.
type Order struct {
	ID         string
	CustomerID string
	ItemSKU    string
	Quantity   int
	Amount     float64
	Status     Status
}

// Event types published for an order.
const (
	EventCreated = "order.created"
	EventFailed  = "order.failed"
)

// Failure reasons carried by order.failed events.
const (
	ReasonOutOfStock      = "out_of_stock"
	ReasonPaymentDeclined = "payment_declined"
	ReasonPaymentTimeout  = "payment_timeout"
	ReasonUnknown         = "unknown"
)

// Event announces the outcome of placing an order.
type Event struct {
	EventID    string
	Type       string
	OrderID    string
	CustomerID string
	ItemSKU    string
	Quantity   int
	Amount     float64
	Reason     string // empty for order.created
	OccurredAt time.Time
}
