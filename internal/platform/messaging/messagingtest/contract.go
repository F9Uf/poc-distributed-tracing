// Package messagingtest is the contract every messaging transport must pass
// when wrapped by the tracing decorator. A new adapter calls RunContract from
// its own test with a factory for its Publisher and Subscriber.
package messagingtest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging"
)

// Transport is a raw (untraced) publisher/subscriber pair connected to the
// same broker.
type Transport struct {
	Publisher  messaging.Publisher
	Subscriber messaging.Subscriber
}

// Factory builds a fresh transport for one subtest. The suite closes it.
type Factory func(t *testing.T) Transport

// Timeout bounds how long the suite waits for a message to arrive. Real
// brokers need longer than in-memory ones (consumer group join).
var Timeout = 30 * time.Second

type delivery struct {
	msg messaging.Message
	sc  trace.SpanContext
}

type fixture struct {
	rec *tracetest.SpanRecorder
	tp  *sdktrace.TracerProvider
	pub messaging.Publisher
	sub messaging.Subscriber
}

func newFixture(t *testing.T, factory Factory) fixture {
	t.Helper()
	tr := factory(t)
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prop := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
	opts := []messaging.Option{
		messaging.WithTracerProvider(tp),
		messaging.WithPropagator(prop),
		messaging.WithConsumerGroup("contract-group"),
	}
	f := fixture{
		rec: rec,
		tp:  tp,
		pub: messaging.NewTracingPublisher(tr.Publisher, opts...),
		sub: messaging.NewTracingSubscriber(tr.Subscriber, opts...),
	}
	t.Cleanup(func() {
		_ = f.pub.Close()
		_ = f.sub.Close()
	})
	return f
}

// subscribe runs Subscribe in the background, forwarding each delivery (and
// the span context the handler saw) to the returned channel. handlerErr is
// what the handler returns.
func (f fixture) subscribe(t *testing.T, topic string, handlerErr error) <-chan delivery {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan delivery, 16)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = f.sub.Subscribe(ctx, topic, func(ctx context.Context, msg messaging.Message) error {
			got <- delivery{msg: msg, sc: trace.SpanContextFromContext(ctx)}
			return handlerErr
		})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return got
}

func receive(t *testing.T, got <-chan delivery) delivery {
	t.Helper()
	select {
	case d := <-got:
		return d
	case <-time.After(Timeout):
		t.Fatalf("no message delivered within %s", Timeout)
		return delivery{}
	}
}

// endedSpan waits for an ended span of the given kind (the consumer span ends
// after the handler returns, so it may lag the delivery).
func (f fixture) endedSpan(t *testing.T, kind trace.SpanKind) sdktrace.ReadOnlySpan {
	t.Helper()
	deadline := time.Now().Add(Timeout)
	for time.Now().Before(deadline) {
		for _, s := range f.rec.Ended() {
			if s.SpanKind() == kind {
				return s
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no ended %s span recorded", kind)
	return nil
}

func uniqueTopic(t *testing.T) string {
	return fmt.Sprintf("contract-%d", time.Now().UnixNano())
}

// RunContract runs the messaging contract against the transport the factory
// builds.
func RunContract(t *testing.T, factory Factory) {
	t.Run("publish then consume preserves the trace and parents the consumer span on the producer span", func(t *testing.T) {
		f := newFixture(t, factory)
		topic := uniqueTopic(t)
		got := f.subscribe(t, topic, nil)

		ctx, request := f.tp.Tracer("contract").Start(context.Background(), "request")
		err := f.pub.Publish(ctx, messaging.Message{
			Topic:   topic,
			Key:     "order-42",
			Value:   []byte(`{"hello":"world"}`),
			Headers: map[string]string{"x-custom": "kept"},
		})
		request.End()
		if err != nil {
			t.Fatalf("Publish: %v", err)
		}

		d := receive(t, got)
		producer := f.endedSpan(t, trace.SpanKindProducer)
		consumer := f.endedSpan(t, trace.SpanKindConsumer)
		traceID := request.SpanContext().TraceID()

		// Payload and headers round-trip.
		if d.msg.Topic != topic || d.msg.Key != "order-42" || string(d.msg.Value) != `{"hello":"world"}` {
			t.Errorf("delivered message = %+v", d.msg)
		}
		if d.msg.Headers["x-custom"] != "kept" {
			t.Errorf("custom header = %q, want kept (headers %v)", d.msg.Headers["x-custom"], d.msg.Headers)
		}
		if tp := d.msg.Headers["traceparent"]; tp == "" {
			t.Errorf("no traceparent header delivered (headers %v)", d.msg.Headers)
		}

		// One trace from request through producer to consumer.
		if d.sc.TraceID() != traceID {
			t.Errorf("handler trace ID = %s, want %s", d.sc.TraceID(), traceID)
		}
		if producer.SpanContext().TraceID() != traceID || producer.Parent().SpanID() != request.SpanContext().SpanID() {
			t.Errorf("producer span is not a child of the request span")
		}
		if consumer.SpanContext().TraceID() != traceID {
			t.Errorf("consumer trace ID = %s, want %s", consumer.SpanContext().TraceID(), traceID)
		}
		if consumer.Parent().SpanID() != producer.SpanContext().SpanID() {
			t.Errorf("consumer parent = %s, want producer span %s", consumer.Parent().SpanID(), producer.SpanContext().SpanID())
		}
		if len(consumer.Links()) != 0 {
			t.Errorf("consumer span has %d links, want parent/child only", len(consumer.Links()))
		}
		if d.sc.SpanID() != consumer.SpanContext().SpanID() {
			t.Errorf("handler context does not carry the consumer span")
		}

		// OTel messaging semantic conventions.
		if producer.Name() != "send "+topic {
			t.Errorf("producer span name = %q, want %q", producer.Name(), "send "+topic)
		}
		if consumer.Name() != "process "+topic {
			t.Errorf("consumer span name = %q, want %q", consumer.Name(), "process "+topic)
		}
		wantAttrs(t, "producer", producer.Attributes(), map[string]string{
			"messaging.system":            "kafka",
			"messaging.destination.name":  topic,
			"messaging.operation.name":    "send",
			"messaging.operation.type":    "send",
			"messaging.kafka.message.key": "order-42",
		})
		wantAttrs(t, "consumer", consumer.Attributes(), map[string]string{
			"messaging.system":              "kafka",
			"messaging.destination.name":    topic,
			"messaging.operation.name":      "process",
			"messaging.operation.type":      "process",
			"messaging.kafka.message.key":   "order-42",
			"messaging.consumer.group.name": "contract-group",
		})
	})

	t.Run("a failing handler marks the consumer span as an error", func(t *testing.T) {
		f := newFixture(t, factory)
		topic := uniqueTopic(t)
		got := f.subscribe(t, topic, errors.New("boom"))

		if err := f.pub.Publish(context.Background(), messaging.Message{Topic: topic, Key: "k", Value: []byte("v")}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		receive(t, got)
		consumer := f.endedSpan(t, trace.SpanKindConsumer)
		if consumer.Status().Code != codes.Error {
			t.Errorf("consumer span status = %v, want Error", consumer.Status())
		}
	})

	t.Run("a failing handler stops the subscription with its error, leaving the message uncommitted", func(t *testing.T) {
		f := newFixture(t, factory)
		topic := uniqueTopic(t)
		boom := errors.New("boom")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		calls := make(chan struct{}, 16)
		done := make(chan error, 1)
		go func() {
			done <- f.sub.Subscribe(ctx, topic, func(context.Context, messaging.Message) error {
				calls <- struct{}{}
				return boom
			})
		}()

		for _, v := range []string{"first", "second"} {
			if err := f.pub.Publish(context.Background(), messaging.Message{Topic: topic, Key: "k", Value: []byte(v)}); err != nil {
				t.Fatalf("Publish: %v", err)
			}
		}
		select {
		case err := <-done:
			if !errors.Is(err, boom) {
				t.Fatalf("Subscribe returned %v, want it to wrap the handler error", err)
			}
		case <-time.After(Timeout):
			t.Fatalf("Subscribe did not return within %s after the handler failed", Timeout)
		}
		if n := len(calls); n != 1 {
			t.Errorf("handler called %d times, want 1 (no delivery after the failure)", n)
		}
	})

	t.Run("publish does not mutate the caller's headers", func(t *testing.T) {
		f := newFixture(t, factory)
		headers := map[string]string{"x-custom": "kept"}
		if err := f.pub.Publish(context.Background(), messaging.Message{Topic: uniqueTopic(t), Value: []byte("v"), Headers: headers}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if len(headers) != 1 {
			t.Errorf("caller headers mutated: %v", headers)
		}
	})
}

func wantAttrs(t *testing.T, span string, attrs []attribute.KeyValue, want map[string]string) {
	t.Helper()
	have := map[string]string{}
	for _, kv := range attrs {
		have[string(kv.Key)] = kv.Value.Emit()
	}
	for k, v := range want {
		if have[k] != v {
			t.Errorf("%s span attribute %s = %q, want %q", span, k, have[k], v)
		}
	}
}
