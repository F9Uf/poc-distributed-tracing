package consumer

import (
	"context"
	"errors"
)

// ErrInvalidEvent marks an event that can never be processed (unknown type,
// missing IDs). Retrying it is pointless.
var ErrInvalidEvent = errors.New("invalid order event")

// OrderRepository is the driven port persisting orders and their events.
type OrderRepository interface {
	// Save upserts the order and inserts its event in one transaction.
	// Saving the same event twice is a no-op for the event row.
	Save(ctx context.Context, r Record) error
}
