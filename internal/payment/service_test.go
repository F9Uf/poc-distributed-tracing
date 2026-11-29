package payment_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/F9Uf/poc-distributed-tracing/internal/payment"
)

var testTracer = noop.NewTracerProvider().Tracer("test")

func TestChargeApprovesAmountAtOrBelowLimit(t *testing.T) {
	svc := payment.NewService(0, testTracer)
	if err := svc.Charge(context.Background(), "o-1", "cust-1", 10000); err != nil {
		t.Fatalf("Charge(10000) = %v, want approved", err)
	}
}

func TestChargeDeclinesAmountAboveLimit(t *testing.T) {
	svc := payment.NewService(0, testTracer)
	err := svc.Charge(context.Background(), "o-1", "cust-1", 10000.01)
	if !errors.Is(err, payment.ErrDeclined) {
		t.Fatalf("Charge(10000.01) = %v, want ErrDeclined", err)
	}
}

func TestChargeSlowCustomerWaitsBeforeApproving(t *testing.T) {
	const delay = 50 * time.Millisecond
	svc := payment.NewService(delay, testTracer)

	start := time.Now()
	if err := svc.Charge(context.Background(), "o-1", payment.SlowCustomerID, 10); err != nil {
		t.Fatalf("Charge = %v, want approved", err)
	}
	if elapsed := time.Since(start); elapsed < delay {
		t.Errorf("elapsed %v, want at least %v", elapsed, delay)
	}
}

func TestChargeSlowCustomerStopsWhenContextCancelled(t *testing.T) {
	svc := payment.NewService(10*time.Second, testTracer)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err := svc.Charge(ctx, "o-1", payment.SlowCustomerID, 10)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Charge = %v, want context.DeadlineExceeded", err)
	}
}
