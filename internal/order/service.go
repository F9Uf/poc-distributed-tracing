package order

import (
	"context"

	"github.com/google/uuid"
)

// Service places orders. Payment and event publishing are added by later tickets.
type Service struct {
	inventory InventoryPort
}

func NewService(inventory InventoryPort) *Service { return &Service{inventory: inventory} }

// PlaceOrder reserves stock, then confirms the order. On failure the returned
// Order still carries the ID so callers can report it.
func (s *Service) PlaceOrder(ctx context.Context, req PlaceOrderRequest) (Order, error) {
	o := Order{
		ID:         uuid.NewString(),
		CustomerID: req.CustomerID,
		ItemSKU:    req.ItemSKU,
		Quantity:   req.Quantity,
		Amount:     req.Amount,
	}
	if err := s.inventory.Reserve(ctx, o.ID, o.ItemSKU, o.Quantity); err != nil {
		return o, err
	}
	o.Status = StatusConfirmed
	return o, nil
}
