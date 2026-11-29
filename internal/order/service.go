package order

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Service places orders: reserve stock, charge payment, compensate on failure,
// and announce the outcome as an order event.
type Service struct {
	inventory InventoryPort
	payment   PaymentPort
	events    EventPublisherPort
	tracer    trace.Tracer
}

// NewService returns a Service. tracer records the explicit business spans
// ("place order", "compensate order").
func NewService(inventory InventoryPort, payment PaymentPort, events EventPublisherPort, tracer trace.Tracer) *Service {
	return &Service{inventory: inventory, payment: payment, events: events, tracer: tracer}
}

// PlaceOrder reserves stock, then charges payment. If the charge fails the
// reservation is released (compensation). Every outcome publishes one event:
// order.created on success, order.failed with a reason otherwise. On failure
// the returned Order still carries the ID so callers can report it.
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
		s.publish(ctx, span, o, EventFailed, reasonFor(err))
		return o, err
	}
	if err := s.payment.Charge(ctx, o.ID, o.CustomerID, o.Amount); err != nil {
		span.SetStatus(codes.Error, err.Error())
		s.compensate(ctx, o.ID)
		s.publish(ctx, span, o, EventFailed, reasonFor(err))
		return o, err
	}
	o.Status = StatusConfirmed
	s.publish(ctx, span, o, EventCreated, "")
	return o, nil
}

// publish announces the outcome. It is best effort: the checkout outcome has
// already happened, so a publish failure is recorded on the span but does not
// change the result returned to the caller.
func (s *Service) publish(ctx context.Context, span trace.Span, o Order, eventType, reason string) {
	err := s.events.PublishOrderEvent(ctx, Event{
		EventID:    uuid.NewString(),
		Type:       eventType,
		OrderID:    o.ID,
		CustomerID: o.CustomerID,
		ItemSKU:    o.ItemSKU,
		Quantity:   o.Quantity,
		Amount:     o.Amount,
		Reason:     reason,
		OccurredAt: time.Now().UTC(),
	})
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish order event: "+err.Error())
		slog.ErrorContext(ctx, "publish order event failed", "order_id", o.ID, "event_type", eventType, "error", err)
	}
}

func reasonFor(err error) string {
	switch {
	case errors.Is(err, ErrOutOfStock):
		return ReasonOutOfStock
	case errors.Is(err, ErrPaymentDeclined):
		return ReasonPaymentDeclined
	case errors.Is(err, ErrPaymentTimeout):
		return ReasonPaymentTimeout
	default:
		return ReasonUnknown
	}
}

// compensate releases the stock reserved for orderID after a failed charge.
// The release is best effort: its error is recorded but does not replace the
// original failure.
func (s *Service) compensate(ctx context.Context, orderID string) {
	ctx, span := s.tracer.Start(ctx, "compensate order", trace.WithAttributes(attribute.String("order.id", orderID)))
	defer span.End()
	if err := s.inventory.Release(ctx, orderID); err != nil {
		span.SetStatus(codes.Error, err.Error())
		slog.ErrorContext(ctx, "release stock failed", "order_id", orderID, "error", err)
	}
}
