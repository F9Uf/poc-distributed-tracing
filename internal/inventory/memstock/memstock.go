// Package memstock is an in-memory StockRepository seeded at construction.
package memstock

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/inventory"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/tracing"
)

const instrumentationName = tracing.ModulePath + "internal/inventory/memstock"

type reservation struct {
	sku      string
	quantity int
}

// Repository holds stock levels and reservations in memory.
type Repository struct {
	mu           sync.Mutex
	stock        map[string]int
	reservations map[string]reservation
	tracer       trace.Tracer
}

var _ inventory.StockRepository = (*Repository)(nil)

// Option configures a Repository.
type Option func(*Repository)

// WithTracerProvider overrides the global tracer provider (tests).
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(r *Repository) { r.tracer = tracing.Tracer(tp, instrumentationName) }
}

// New seeds the repository with the given stock levels. Every call runs in
// its own span ("memstock.Take", "memstock.Return").
func New(seed map[string]int, opts ...Option) *Repository {
	stock := make(map[string]int, len(seed))
	for sku, qty := range seed {
		stock[sku] = qty
	}
	r := &Repository{stock: stock, reservations: map[string]reservation{}, tracer: tracing.Tracer(nil, instrumentationName)}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Take implements inventory.StockRepository.
func (r *Repository) Take(ctx context.Context, orderID, sku string, quantity int) (err error) {
	_, span := r.tracer.Start(ctx, "memstock.Take", trace.WithAttributes(
		attribute.String("order.id", orderID), attribute.String("item.sku", sku), attribute.Int("item.quantity", quantity)))
	defer func() { tracing.End(span, err) }()
	r.mu.Lock()
	defer r.mu.Unlock()
	available, ok := r.stock[sku]
	if !ok {
		return inventory.ErrUnknownSKU
	}
	if available < quantity {
		return inventory.ErrOutOfStock
	}
	r.stock[sku] = available - quantity
	span.SetAttributes(attribute.Int("stock.remaining", available-quantity))
	r.reservations[orderID] = reservation{sku: sku, quantity: quantity}
	return nil
}

// Return implements inventory.StockRepository.
func (r *Repository) Return(ctx context.Context, orderID string) (err error) {
	_, span := r.tracer.Start(ctx, "memstock.Return", trace.WithAttributes(attribute.String("order.id", orderID)))
	defer func() { tracing.End(span, err) }()
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.reservations[orderID]
	span.SetAttributes(attribute.Bool("reservation.found", ok))
	if !ok {
		return nil
	}
	r.stock[res.sku] += res.quantity
	delete(r.reservations, orderID)
	return nil
}
