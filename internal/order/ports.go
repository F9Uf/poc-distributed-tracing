package order

import (
	"context"
	"errors"
)

// ErrOutOfStock is returned when inventory cannot cover the requested quantity.
var ErrOutOfStock = errors.New("out of stock")

// InventoryPort is the driven port to the inventory context.
type InventoryPort interface {
	Reserve(ctx context.Context, orderID, sku string, quantity int) error
	Release(ctx context.Context, orderID string) error
}
