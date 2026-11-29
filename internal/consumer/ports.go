package consumer

import (
	"context"
	"errors"
)

// ErrInvalidEvent marks an event that can never be processed (unknown type,
// missing IDs). Retrying it is pointless.
var ErrInvalidEvent = errors.New("invalid order event")

// ErrRejected marks an order the repository refuses permanently (e.g. it
// violates a constraint). Repositories wrap their error with it; retrying is
// pointless.
var ErrRejected = errors.New("order rejected by repository")

// IsPermanent reports whether err can never succeed on retry. Any other error
// (a timeout, a dropped connection) is transient.
func IsPermanent(err error) bool {
	return errors.Is(err, ErrInvalidEvent) || errors.Is(err, ErrRejected)
}

// OrderRepository is the driven port persisting orders and their events.
type OrderRepository interface {
	// Save upserts the order and inserts its event in one transaction.
	// Saving the same event twice is a no-op for the event row. A permanent
	// refusal wraps ErrRejected.
	Save(ctx context.Context, r Record) error
}
