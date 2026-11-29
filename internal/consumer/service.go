package consumer

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/tracing"
)

// Service records order events.
type Service struct {
	repo   OrderRepository
	tracer trace.Tracer
}

// NewService returns a Service persisting through repo. tracer records the
// "handle order event" business span.
func NewService(repo OrderRepository, tracer trace.Tracer) *Service {
	return &Service{repo: repo, tracer: tracer}
}

// HandleOrderEvent persists e: the order with the status the event implies,
// plus the event row. It returns ErrInvalidEvent for events that can never be
// processed, and the repository's error otherwise.
func (s *Service) HandleOrderEvent(ctx context.Context, e Event) (err error) {
	ctx, span := s.tracer.Start(ctx, "handle order event", trace.WithAttributes(
		attribute.String("order.id", e.OrderID), attribute.String("event.id", e.EventID),
		attribute.String("event.type", e.Type)))
	defer func() { tracing.End(span, err) }()
	var status Status
	switch e.Type {
	case EventCreated:
		status = StatusConfirmed
	case EventFailed:
		status = StatusFailed
	default:
		return fmt.Errorf("%w: unknown event type %q", ErrInvalidEvent, e.Type)
	}
	if e.EventID == "" || e.OrderID == "" {
		return fmt.Errorf("%w: missing event_id or order_id", ErrInvalidEvent)
	}
	err = s.repo.Save(ctx, Record{
		Order: Order{
			ID: e.OrderID, CustomerID: e.CustomerID, ItemSKU: e.ItemSKU,
			Quantity: e.Quantity, Amount: e.Amount, Status: status, TraceID: e.TraceID,
		},
		Event: OrderEvent{
			ID: e.EventID, OrderID: e.OrderID, Type: e.Type,
			Payload: e.Payload, TraceID: e.TraceID,
		},
	})
	if err != nil {
		return fmt.Errorf("save order %s: %w", e.OrderID, err)
	}
	return nil
}
