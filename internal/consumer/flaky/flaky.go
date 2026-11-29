// Package flaky is a demo decorator of consumer.OrderRepository: it makes the
// first saves of one customer's events fail with a transient error, so the
// consumer's retries can be seen in a trace (the cust-flaky scenario).
package flaky

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/consumer"
)

// ErrUnavailable is the injected transient failure.
var ErrUnavailable = errors.New("repository temporarily unavailable (injected)")

// Repository fails the first Failures saves of every event of Customer, then
// delegates. Attempts are counted per event ID, in memory.
type Repository struct {
	next     consumer.OrderRepository
	customer string
	failures int

	mu       sync.Mutex
	attempts map[string]int
}

var _ consumer.OrderRepository = (*Repository)(nil)

// New wraps next so events of customer fail failures times before saving.
func New(next consumer.OrderRepository, customer string, failures int) *Repository {
	return &Repository{next: next, customer: customer, failures: failures, attempts: map[string]int{}}
}

// Save fails transiently for the configured customer until it has been
// attempted failures times for this event, then saves through next.
func (r *Repository) Save(ctx context.Context, rec consumer.Record) error {
	if rec.Order.CustomerID != r.customer {
		return r.next.Save(ctx, rec)
	}
	r.mu.Lock()
	r.attempts[rec.Event.ID]++
	n := r.attempts[rec.Event.ID]
	if n > r.failures {
		delete(r.attempts, rec.Event.ID)
	}
	r.mu.Unlock()
	if n <= r.failures {
		// No span of its own: mark the caller's span (the service span) so the
		// injected failure is visible next to the attempt that hit it.
		trace.SpanFromContext(ctx).AddEvent("failure injected", trace.WithAttributes(
			attribute.Int("flaky.attempt", n), attribute.Int("flaky.failures", r.failures)))
		return fmt.Errorf("attempt %d for event %s: %w", n, rec.Event.ID, ErrUnavailable)
	}
	return r.next.Save(ctx, rec)
}
