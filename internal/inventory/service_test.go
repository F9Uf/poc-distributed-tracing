package inventory_test

import (
	"context"
	"errors"
	"testing"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/F9Uf/poc-distributed-tracing/internal/inventory"
	"github.com/F9Uf/poc-distributed-tracing/internal/inventory/memstock"
)

func newService() *inventory.Service {
	return inventory.NewService(memstock.New(map[string]int{"SKU-001": 1000, "SKU-RARE": 1}), noop.NewTracerProvider().Tracer("test"))
}

func TestReserveDecrementsStock(t *testing.T) {
	svc := newService()
	if err := svc.Reserve(context.Background(), "o-1", "SKU-RARE", 1); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
}

func TestReserveOutOfStock(t *testing.T) {
	svc := newService()
	err := svc.Reserve(context.Background(), "o-1", "SKU-RARE", 2)
	if !errors.Is(err, inventory.ErrOutOfStock) {
		t.Fatalf("err = %v, want ErrOutOfStock", err)
	}
}

func TestReserveTwiceFailsWhenStockExhausted(t *testing.T) {
	svc := newService()
	ctx := context.Background()
	if err := svc.Reserve(ctx, "o-1", "SKU-RARE", 1); err != nil {
		t.Fatalf("first Reserve: %v", err)
	}
	if err := svc.Reserve(ctx, "o-2", "SKU-RARE", 1); !errors.Is(err, inventory.ErrOutOfStock) {
		t.Fatalf("second Reserve err = %v, want ErrOutOfStock", err)
	}
}

func TestReleaseReturnsStock(t *testing.T) {
	svc := newService()
	ctx := context.Background()
	if err := svc.Reserve(ctx, "o-1", "SKU-RARE", 1); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if err := svc.Release(ctx, "o-1"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := svc.Reserve(ctx, "o-2", "SKU-RARE", 1); err != nil {
		t.Fatalf("Reserve after release: %v", err)
	}
}

func TestReserveUnknownSKU(t *testing.T) {
	err := newService().Reserve(context.Background(), "o-1", "SKU-NOPE", 1)
	if !errors.Is(err, inventory.ErrUnknownSKU) {
		t.Fatalf("err = %v, want ErrUnknownSKU", err)
	}
}

func TestReserveRejectsNonPositiveQuantity(t *testing.T) {
	err := newService().Reserve(context.Background(), "o-1", "SKU-001", 0)
	if !errors.Is(err, inventory.ErrInvalidQuantity) {
		t.Fatalf("err = %v, want ErrInvalidQuantity", err)
	}
}
