// Package inventory is the inventory domain: reserving and releasing stock for orders.
// It knows nothing about HTTP or OpenTelemetry.
package inventory

import (
	"context"
	"errors"
)

var (
	ErrOutOfStock      = errors.New("out of stock")
	ErrUnknownSKU      = errors.New("unknown sku")
	ErrInvalidQuantity = errors.New("quantity must be positive")
)

// StockRepository is the driven port over stock levels and reservations.
// Take and Return must be atomic with respect to each other.
type StockRepository interface {
	// Take removes quantity of sku for orderID. It returns ErrOutOfStock if
	// there is not enough stock and ErrUnknownSKU if the sku is not stocked.
	Take(ctx context.Context, orderID, sku string, quantity int) error
	// Return puts back the stock reserved for orderID. It is a no-op when the
	// order holds no reservation.
	Return(ctx context.Context, orderID string) error
}

// Service manages stock reservations.
type Service struct {
	stock StockRepository
}

func NewService(stock StockRepository) *Service { return &Service{stock: stock} }

// Reserve holds quantity of sku for orderID.
func (s *Service) Reserve(ctx context.Context, orderID, sku string, quantity int) error {
	if quantity <= 0 {
		return ErrInvalidQuantity
	}
	return s.stock.Take(ctx, orderID, sku, quantity)
}

// Release gives back whatever orderID reserved.
func (s *Service) Release(ctx context.Context, orderID string) error {
	return s.stock.Return(ctx, orderID)
}
