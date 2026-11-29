// Package payment is the payment domain: deciding whether a charge is approved.
// It knows nothing about HTTP; it records its own business span through the
// OpenTelemetry trace API (a tracer is injected).
package payment

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/tracing"
)

// ErrDeclined is returned when a charge is refused.
var ErrDeclined = errors.New("payment declined")

// SlowCustomerID is the deterministic customer whose charges are slow.
const SlowCustomerID = "cust-slow"

// declineAbove is the largest amount that is approved.
const declineAbove = 10000

// Service decides charges.
type Service struct {
	slowDelay time.Duration
	tracer    trace.Tracer
}

// NewService returns a Service that waits slowDelay before approving charges
// for SlowCustomerID. tracer records the "charge payment" span.
func NewService(slowDelay time.Duration, tracer trace.Tracer) *Service {
	return &Service{slowDelay: slowDelay, tracer: tracer}
}

// Charge approves or declines a charge for orderID. Amounts above the limit are
// declined. Charges for SlowCustomerID wait before deciding, and stop early
// with the context's error if the caller gives up.
func (s *Service) Charge(ctx context.Context, orderID, customerID string, amount float64) (err error) {
	ctx, span := s.tracer.Start(ctx, "charge payment", trace.WithAttributes(
		attribute.String("order.id", orderID),
		attribute.String("customer.id", customerID),
		attribute.Float64("payment.amount", amount),
	))
	defer func() { tracing.End(span, err) }()
	if customerID == SlowCustomerID {
		span.AddEvent("slow customer: delaying decision", trace.WithAttributes(
			attribute.String("payment.delay", s.slowDelay.String())))
		timer := time.NewTimer(s.slowDelay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	approved := amount <= declineAbove
	span.SetAttributes(attribute.Bool("payment.approved", approved))
	if !approved {
		return ErrDeclined
	}
	return nil
}
