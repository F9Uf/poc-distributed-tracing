package order

import (
	"context"

	"github.com/google/uuid"
)

// Service places orders. Ports (inventory, payment, event publisher) are
// added by later tickets; for now every order is confirmed.
type Service struct{}

func NewService() *Service { return &Service{} }

// PlaceOrder runs the checkout flow for one order.
func (s *Service) PlaceOrder(ctx context.Context, req PlaceOrderRequest) (Order, error) {
	return Order{
		ID:         uuid.NewString(),
		CustomerID: req.CustomerID,
		ItemSKU:    req.ItemSKU,
		Quantity:   req.Quantity,
		Amount:     req.Amount,
		Status:     StatusConfirmed,
	}, nil
}
