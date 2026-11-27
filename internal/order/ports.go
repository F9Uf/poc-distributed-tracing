package order

import (
	"context"
	"errors"
)

var (
	// ErrOutOfStock is returned when inventory cannot cover the requested quantity.
	ErrOutOfStock = errors.New("out of stock")
	// ErrPaymentDeclined is returned when payment refuses the charge.
	ErrPaymentDeclined = errors.New("payment declined")
	// ErrPaymentTimeout is returned when payment does not answer within its deadline.
	ErrPaymentTimeout = errors.New("payment timeout")
)

// InventoryPort is the driven port to the inventory context.
type InventoryPort interface {
	Reserve(ctx context.Context, orderID, sku string, quantity int) error
	Release(ctx context.Context, orderID string) error
}

// PaymentPort is the driven port to the payment context.
type PaymentPort interface {
	Charge(ctx context.Context, orderID, customerID string, amount float64) error
}

// EventPublisherPort is the driven port that announces order outcomes.
type EventPublisherPort interface {
	PublishOrderEvent(ctx context.Context, e Event) error
}
