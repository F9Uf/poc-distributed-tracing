// Package inventory is the inventory domain: reserving and releasing stock for orders.
// It knows nothing about HTTP; it records its own business spans through the
// OpenTelemetry trace API (a tracer is injected).
package inventory

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/tracing"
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
	stock  StockRepository
	tracer trace.Tracer
}

// NewService returns a Service. tracer records the business spans
// ("reserve stock", "release stock").
func NewService(stock StockRepository, tracer trace.Tracer) *Service {
	return &Service{stock: stock, tracer: tracer}
}

// Reserve holds quantity of sku for orderID.
func (s *Service) Reserve(ctx context.Context, orderID, sku string, quantity int) (err error) {
	ctx, span := s.tracer.Start(ctx, "reserve stock", trace.WithAttributes(
		attribute.String("order.id", orderID),
		attribute.String("item.sku", sku),
		attribute.Int("item.quantity", quantity),
	))
	defer func() { tracing.End(span, err) }()
	if quantity <= 0 {
		return ErrInvalidQuantity
	}
	return s.stock.Take(ctx, orderID, sku, quantity)
}

// Release gives back whatever orderID reserved.
func (s *Service) Release(ctx context.Context, orderID string) (err error) {
	ctx, span := s.tracer.Start(ctx, "release stock", trace.WithAttributes(attribute.String("order.id", orderID)))
	defer func() { tracing.End(span, err) }()
	return s.stock.Return(ctx, orderID)
}
