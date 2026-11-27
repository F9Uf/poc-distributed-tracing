package messaging

import (
	"context"
	"maps"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

const instrumentationName = "github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging"

type config struct {
	tp     trace.TracerProvider
	prop   propagation.TextMapPropagator
	system attribute.KeyValue
	group  string
}

// Option configures the tracing decorator.
type Option func(*config)

// WithTracerProvider sets the provider (default: the global one).
func WithTracerProvider(tp trace.TracerProvider) Option { return func(c *config) { c.tp = tp } }

// WithPropagator sets the propagator (default: the global one).
func WithPropagator(p propagation.TextMapPropagator) Option { return func(c *config) { c.prop = p } }

// WithSystem sets messaging.system (default: kafka).
func WithSystem(system string) Option {
	return func(c *config) { c.system = semconv.MessagingSystemKey.String(system) }
}

// WithConsumerGroup sets messaging.consumer.group.name on consumer spans.
func WithConsumerGroup(group string) Option { return func(c *config) { c.group = group } }

func newConfig(opts []Option) config {
	c := config{system: semconv.MessagingSystemKafka}
	for _, o := range opts {
		o(&c)
	}
	if c.tp == nil {
		c.tp = otel.GetTracerProvider()
	}
	if c.prop == nil {
		c.prop = otel.GetTextMapPropagator()
	}
	return c
}

func (c config) attrs(msg Message, op string, opType attribute.KeyValue) []attribute.KeyValue {
	a := []attribute.KeyValue{
		c.system,
		semconv.MessagingDestinationName(msg.Topic),
		semconv.MessagingOperationName(op),
		opType,
		semconv.MessagingMessageBodySize(len(msg.Value)),
	}
	if msg.Key != "" {
		a = append(a, semconv.MessagingKafkaMessageKey(msg.Key))
	}
	return a
}

// NewTracingPublisher wraps next so every Publish runs in a PRODUCER span
// whose context is injected into the message headers.
func NewTracingPublisher(next Publisher, opts ...Option) Publisher {
	c := newConfig(opts)
	return &tracingPublisher{next: next, cfg: c, tracer: c.tp.Tracer(instrumentationName)}
}

type tracingPublisher struct {
	next   Publisher
	cfg    config
	tracer trace.Tracer
}

func (p *tracingPublisher) Publish(ctx context.Context, msg Message) error {
	ctx, span := p.tracer.Start(ctx, "send "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(p.cfg.attrs(msg, "send", semconv.MessagingOperationTypeSend)...),
	)
	defer span.End()

	// Never mutate the caller's map.
	msg.Headers = maps.Clone(msg.Headers)
	if msg.Headers == nil {
		msg.Headers = map[string]string{}
	}
	p.cfg.prop.Inject(ctx, propagation.MapCarrier(msg.Headers))

	if err := p.next.Publish(ctx, msg); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	return nil
}

func (p *tracingPublisher) Close() error { return p.next.Close() }

// NewTracingSubscriber wraps next so every delivered message is handled in a
// CONSUMER span that is a child (not a link) of the producer span found in
// the headers. Parent/child keeps one tree for OpenSearch Trace Analytics.
func NewTracingSubscriber(next Subscriber, opts ...Option) Subscriber {
	c := newConfig(opts)
	return &tracingSubscriber{next: next, cfg: c, tracer: c.tp.Tracer(instrumentationName)}
}

type tracingSubscriber struct {
	next   Subscriber
	cfg    config
	tracer trace.Tracer
}

func (s *tracingSubscriber) Subscribe(ctx context.Context, topic string, h Handler) error {
	return s.next.Subscribe(ctx, topic, func(ctx context.Context, msg Message) error {
		ctx = s.cfg.prop.Extract(ctx, propagation.MapCarrier(msg.Headers))
		attrs := s.cfg.attrs(msg, "process", semconv.MessagingOperationTypeProcess)
		if s.cfg.group != "" {
			attrs = append(attrs, semconv.MessagingConsumerGroupName(s.cfg.group))
		}
		ctx, span := s.tracer.Start(ctx, "process "+msg.Topic,
			trace.WithSpanKind(trace.SpanKindConsumer),
			trace.WithAttributes(attrs...),
		)
		defer span.End()
		if err := h(ctx, msg); err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return err
		}
		return nil
	})
}

func (s *tracingSubscriber) Close() error { return s.next.Close() }
