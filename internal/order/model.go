// Package order is the order domain: placing an order (the checkout flow).
// It knows nothing about HTTP, Kafka or OpenTelemetry transport details.
package order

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
