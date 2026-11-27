// Package messaging is the pluggable messaging contract. Services depend only
// on these types; transports (franz-go, in-memory, ...) live in sub-packages
// and trace propagation lives once, in the tracing decorator.
package messaging

import "context"

// Message is a transport-neutral record. Headers carry metadata such as the
// W3C trace context; Value is the opaque payload.
type Message struct {
	Topic, Key string
	Value      []byte
	Headers    map[string]string
}

// Publisher sends messages.
type Publisher interface {
	Publish(ctx context.Context, msg Message) error
	Close() error
}

// Handler processes one consumed message.
type Handler func(ctx context.Context, msg Message) error

// Subscriber delivers messages of a topic to a Handler. Subscribe blocks until
// ctx is cancelled or the transport fails.
type Subscriber interface {
	Subscribe(ctx context.Context, topic string, h Handler) error
	Close() error
}
