package order

import (
	"context"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Service places orders: reserve stock, charge payment, compensate on failure.
type Service struct {
	inventory InventoryPort
	payment   PaymentPort
	tracer    trace.Tracer
}

// NewService returns a Service. tracer records the explicit business spans
// ("place order", "compensate order").
func NewService(inventory InventoryPort, payment PaymentPort, tracer trace.Tracer) *Service {
	return &Service{inventory: inventory, payment: payment, tracer: tracer}
}

// PlaceOrder reserves stock, then charges payment. If the charge fails the
// reservation is released (compensation). On failure the returned Order still
// carries the ID so callers can report it.
func (s *Service) PlaceOrder(ctx context.Context, req PlaceOrderRequest) (Order, error) {
	o := Order{
		ID:         uuid.NewString(),
		CustomerID: req.CustomerID,
		ItemSKU:    req.ItemSKU,
		Quantity:   req.Quantity,
		Amount:     req.Amount,
	}
	ctx, span := s.tracer.Start(ctx, "place order", trace.WithAttributes(attribute.String("order.id", o.ID)))
	defer span.End()

	if err := s.inventory.Reserve(ctx, o.ID, o.ItemSKU, o.Quantity); err != nil {
		span.SetStatus(codes.Error, err.Error())
		return o, err
	}
	if err := s.payment.Charge(ctx, o.ID, o.CustomerID, o.Amount); err != nil {
		span.SetStatus(codes.Error, err.Error())
		s.compensate(ctx, o.ID)
		return o, err
	}
	o.Status = StatusConfirmed
	return o, nil
}

// compensate releases the stock reserved for orderID after a failed charge.
// The release is best effort: its error is recorded but does not replace the
// original failure.
func (s *Service) compensate(ctx context.Context, orderID string) {
	ctx, span := s.tracer.Start(ctx, "compensate order", trace.WithAttributes(attribute.String("order.id", orderID)))
	defer span.End()
	if err := s.inventory.Release(ctx, orderID); err != nil {
		span.SetStatus(codes.Error, err.Error())
	}
}
