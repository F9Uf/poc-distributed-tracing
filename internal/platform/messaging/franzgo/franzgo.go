// Package franzgo is a Kafka transport for the messaging contract built on
// franz-go. It is a plain byte/header transport: it does not use kotel, since
// trace propagation lives once in the messaging tracing decorator.
package franzgo

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging"
)

// Publisher produces messages synchronously (Publish returns once the broker
// acknowledged the record).
type Publisher struct{ client *kgo.Client }

var _ messaging.Publisher = (*Publisher)(nil)

// NewPublisher connects to brokers. extra options are appended to the
// defaults (e.g. kgo.AllowAutoTopicCreation() in tests).
func NewPublisher(brokers []string, extra ...kgo.Opt) (*Publisher, error) {
	opts := append([]kgo.Opt{kgo.SeedBrokers(brokers...)}, extra...)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("franzgo publisher: %w", err)
	}
	return &Publisher{client: client}, nil
}

// Publish sends msg and waits for the acknowledgement.
func (p *Publisher) Publish(ctx context.Context, msg messaging.Message) error {
	rec := &kgo.Record{Topic: msg.Topic, Value: msg.Value}
	if msg.Key != "" {
		rec.Key = []byte(msg.Key)
	}
	for k, v := range msg.Headers {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return p.client.ProduceSync(ctx, rec).FirstErr()
}

// Close flushes nothing (Publish is synchronous) and closes the client.
func (p *Publisher) Close() error {
	p.client.Close()
	return nil
}

// Subscriber consumes a topic as a member of a consumer group. A group with no
// committed offset starts from the earliest record. Offsets are committed
// after the handler returns for a record; retry and dead-lettering are the
// handler's job, so a handler error does not stop consumption.
type Subscriber struct {
	brokers []string
	group   string
	extra   []kgo.Opt

	mu      sync.Mutex
	clients []*kgo.Client
	closed  bool
}

var _ messaging.Subscriber = (*Subscriber)(nil)

// NewSubscriber returns a Subscriber for consumer group group.
func NewSubscriber(brokers []string, group string, extra ...kgo.Opt) *Subscriber {
	return &Subscriber{brokers: brokers, group: group, extra: extra}
}

// Subscribe consumes topic until ctx is done.
func (s *Subscriber) Subscribe(ctx context.Context, topic string, h messaging.Handler) error {
	opts := append([]kgo.Opt{
		kgo.SeedBrokers(s.brokers...),
		kgo.ConsumerGroup(s.group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	}, s.extra...)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return fmt.Errorf("franzgo subscriber: %w", err)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		client.Close()
		return errors.New("franzgo subscriber closed")
	}
	s.clients = append(s.clients, client)
	s.mu.Unlock()
	defer client.Close()

	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return nil
		}
		var fetchErr error
		fetches.EachError(func(t string, p int32, err error) {
			fetchErr = errors.Join(fetchErr, fmt.Errorf("fetch %s[%d]: %w", t, p, err))
		})
		if fetchErr != nil {
			return fetchErr
		}
		for _, rec := range fetches.Records() {
			_ = h(ctx, toMessage(rec))
			if err := client.CommitRecords(ctx, rec); err != nil && ctx.Err() == nil {
				return fmt.Errorf("commit offset: %w", err)
			}
		}
	}
}

func toMessage(rec *kgo.Record) messaging.Message {
	headers := make(map[string]string, len(rec.Headers))
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	return messaging.Message{Topic: rec.Topic, Key: string(rec.Key), Value: rec.Value, Headers: headers}
}

// Close closes every client opened by Subscribe.
func (s *Subscriber) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for _, c := range s.clients {
		c.Close()
	}
	s.clients = nil
	return nil
}
