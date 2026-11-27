// Package memstock is an in-memory StockRepository seeded at construction.
package memstock

import (
	"context"
	"sync"

	"github.com/F9Uf/poc-distributed-tracing/internal/inventory"
)

type reservation struct {
	sku      string
	quantity int
}

// Repository holds stock levels and reservations in memory.
type Repository struct {
	mu           sync.Mutex
	stock        map[string]int
	reservations map[string]reservation
}

// New seeds the repository with the given stock levels.
func New(seed map[string]int) *Repository {
	stock := make(map[string]int, len(seed))
	for sku, qty := range seed {
		stock[sku] = qty
	}
	return &Repository{stock: stock, reservations: map[string]reservation{}}
}

// Take implements inventory.StockRepository.
func (r *Repository) Take(_ context.Context, orderID, sku string, quantity int) error {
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
	r.reservations[orderID] = reservation{sku: sku, quantity: quantity}
	return nil
}

// Return implements inventory.StockRepository.
func (r *Repository) Return(_ context.Context, orderID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.reservations[orderID]
	if !ok {
		return nil
	}
	r.stock[res.sku] += res.quantity
	delete(r.reservations, orderID)
	return nil
}
