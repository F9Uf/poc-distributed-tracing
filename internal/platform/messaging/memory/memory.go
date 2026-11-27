// Package memory is an in-process messaging transport for tests. It keeps a
// log per topic and every subscriber reads its topic from the beginning
// (like a new Kafka consumer group with offset reset "earliest").
package memory

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging"
)

// ErrClosed is returned after Close.
var ErrClosed = errors.New("memory broker closed")

// Broker is both a messaging.Publisher and a messaging.Subscriber.
type Broker struct {
	mu      sync.Mutex
	logs    map[string][]messaging.Message
	changed chan struct{} // closed and replaced on every publish
	closed  bool
}

var (
	_ messaging.Publisher  = (*Broker)(nil)
	_ messaging.Subscriber = (*Broker)(nil)
)

// NewBroker returns an empty broker.
func NewBroker() *Broker {
	return &Broker{logs: map[string][]messaging.Message{}, changed: make(chan struct{})}
}

// Publish appends a copy of msg to its topic's log.
func (b *Broker) Publish(_ context.Context, msg messaging.Message) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	msg.Value = append([]byte(nil), msg.Value...)
	msg.Headers = maps.Clone(msg.Headers)
	b.logs[msg.Topic] = append(b.logs[msg.Topic], msg)
	close(b.changed)
	b.changed = make(chan struct{})
	return nil
}

// Subscribe delivers every message of topic, in order, until ctx is done. A
// handler error stops delivery and is returned (like an uncommitted offset,
// the message is not consumed).
func (b *Broker) Subscribe(ctx context.Context, topic string, h messaging.Handler) error {
	next := 0
	for {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return ErrClosed
		}
		pending := b.logs[topic][next:]
		changed := b.changed
		b.mu.Unlock()

		for _, msg := range pending {
			msg.Headers = maps.Clone(msg.Headers)
			if err := h(ctx, msg); err != nil {
				return fmt.Errorf("handle %s: %w", topic, err)
			}
			next++
		}
		if len(pending) > 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
		}
	}
}

// Close stops the broker. Blocked subscribers return when their ctx ends.
func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}
