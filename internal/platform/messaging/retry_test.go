package messaging_test

import (
	"context"
	"errors"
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

var errPermanent = errors.New("constraint violated")

// recordingPublisher is a fake DLQ transport.
type recordingPublisher struct {
	published []messaging.Message
	err       error
}

func (p *recordingPublisher) Publish(_ context.Context, msg messaging.Message) error {
	if p.err != nil {
		return p.err
	}
	p.published = append(p.published, msg)
	return nil
}
func (p *recordingPublisher) Close() error { return nil }

type retryFixture struct {
	rec    *tracetest.SpanRecorder
	tp     *sdktrace.TracerProvider
	dlq    *recordingPublisher
	sleeps []time.Duration
	calls  int
}

func newRetryFixture() *retryFixture {
	rec := tracetest.NewSpanRecorder()
	return &retryFixture{rec: rec, tp: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)), dlq: &recordingPublisher{}}
}

// handler wraps a handler that returns results[i] on call i (the last result
// repeats).
func (f *retryFixture) handler(results ...error) messaging.Handler {
	inner := func(context.Context, messaging.Message) error {
		r := results[min(f.calls, len(results)-1)]
		f.calls++
		return r
	}
	prop := propagation.TraceContext{}
	return messaging.NewRetryHandler(inner, messaging.RetryConfig{
		Permanent: func(err error) bool { return errors.Is(err, errPermanent) },
		DLQ: messaging.NewTracingPublisher(f.dlq,
			messaging.WithTracerProvider(f.tp), messaging.WithPropagator(prop)),
		DLQTopic: "order.events.dlq",
		Sleep: func(_ context.Context, d time.Duration) error {
			f.sleeps = append(f.sleeps, d)
			return nil
		},
	}, messaging.WithTracerProvider(f.tp))
}

// process runs h inside a parent span standing in for the consumer span.
func (f *retryFixture) process(h messaging.Handler, msg messaging.Message) (sdktrace.ReadOnlySpan, error) {
	ctx, span := f.tp.Tracer("test").Start(context.Background(), "process order.events")
	err := h(ctx, msg)
	span.End()
	for _, s := range f.rec.Ended() {
		if s.SpanContext().SpanID() == span.SpanContext().SpanID() {
			return s, err
		}
	}
	panic("parent span not recorded")
}

func (f *retryFixture) spansNamed(prefix string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range f.rec.Ended() {
		if len(s.Name()) >= len(prefix) && s.Name()[:len(prefix)] == prefix {
			out = append(out, s)
		}
	}
	return out
}

func attr(s sdktrace.ReadOnlySpan, key string) attribute.Value {
	for _, kv := range s.Attributes() {
		if string(kv.Key) == key {
			return kv.Value
		}
	}
	return attribute.Value{}
}

var orderMsg = messaging.Message{
	Topic: "order.events", Key: "order-1", Value: []byte(`{"customer_id":"cust-1"}`),
	Headers: map[string]string{"traceparent": "00-4bf92f3577b34da6a3ce4e1c4d3e3c1a-00f067aa0ba902b7-01", "x-custom": "kept"},
}

func TestTransientFailuresAreRetriedInAttemptSpansWithExponentialBackoff(t *testing.T) {
	f := newRetryFixture()
	transient := errors.New("connection reset")
	parent, err := f.process(f.handler(transient, transient, nil), orderMsg)
	if err != nil {
		t.Fatalf("handler: %v", err)
	}

	if f.calls != 3 {
		t.Fatalf("calls = %d, want 3", f.calls)
	}
	if want := []time.Duration{200 * time.Millisecond, 400 * time.Millisecond}; !equalDurations(f.sleeps, want) {
		t.Errorf("backoff = %v, want %v", f.sleeps, want)
	}
	attempts := f.spansNamed("attempt ")
	if len(attempts) != 3 {
		t.Fatalf("attempt spans = %d, want 3", len(attempts))
	}
	for i, s := range attempts {
		n := int64(i + 1)
		if s.Name() != "attempt "+string(rune('0'+n)) || attr(s, "messaging.process.attempt").AsInt64() != n {
			t.Errorf("span %d = %q attempt=%v", i, s.Name(), attr(s, "messaging.process.attempt").Emit())
		}
		if s.Parent().SpanID() != parent.SpanContext().SpanID() {
			t.Errorf("attempt %d is not a child of the consumer span", n)
		}
		wantErr := n < 3
		if (s.Status().Code == codes.Error) != wantErr {
			t.Errorf("attempt %d status = %v, want error=%v", n, s.Status(), wantErr)
		}
	}
	if len(f.dlq.published) != 0 {
		t.Errorf("dead-lettered %d messages, want 0", len(f.dlq.published))
	}
	if parent.Status().Code == codes.Error {
		t.Errorf("consumer span status = %v, want not error", parent.Status())
	}
}

func TestPermanentFailureGoesStraightToTheDLQInTheSameTrace(t *testing.T) {
	f := newRetryFixture()
	parent, err := f.process(f.handler(errPermanent), orderMsg)
	if err != nil {
		t.Fatalf("handler: %v (a dead-lettered message counts as handled)", err)
	}

	if f.calls != 1 || len(f.sleeps) != 0 {
		t.Errorf("calls = %d, sleeps = %v; want 1 call, no backoff", f.calls, f.sleeps)
	}
	if len(f.dlq.published) != 1 {
		t.Fatalf("dead-lettered %d messages, want 1", len(f.dlq.published))
	}
	got := f.dlq.published[0]
	if got.Topic != "order.events.dlq" || got.Key != "order-1" || string(got.Value) != string(orderMsg.Value) {
		t.Errorf("dlq message = %+v", got)
	}
	wantHeaders := map[string]string{
		"x-custom":                 "kept",
		"dlq.reason":               "non_retryable",
		"dlq.error":                "constraint violated",
		"dlq.attempts":             "1",
		"dlq.original.topic":       "order.events",
		"dlq.original.traceparent": orderMsg.Headers["traceparent"],
	}
	for k, v := range wantHeaders {
		if got.Headers[k] != v {
			t.Errorf("header %s = %q, want %q", k, got.Headers[k], v)
		}
	}

	producers := f.spansNamed("send order.events.dlq")
	if len(producers) != 1 {
		t.Fatalf("dlq producer spans = %d, want 1", len(producers))
	}
	p := producers[0]
	if p.SpanKind() != trace.SpanKindProducer || p.SpanContext().TraceID() != parent.SpanContext().TraceID() ||
		p.Parent().SpanID() != parent.SpanContext().SpanID() {
		t.Errorf("dlq producer span is not a PRODUCER child of the consumer span")
	}
	if parent.Status().Code != codes.Error {
		t.Errorf("consumer span status = %v, want error", parent.Status())
	}
	if a := f.spansNamed("attempt "); len(a) != 1 || a[0].Status().Code != codes.Error {
		t.Errorf("want exactly one failed attempt span, got %d", len(a))
	}
}

func TestTransientFailureOnEveryAttemptIsDeadLetteredAfterThreeAttempts(t *testing.T) {
	f := newRetryFixture()
	_, err := f.process(f.handler(errors.New("timeout")), orderMsg)
	if err != nil {
		t.Fatalf("handler: %v", err)
	}
	if f.calls != 3 || len(f.dlq.published) != 1 {
		t.Fatalf("calls = %d, dead-lettered = %d; want 3, 1", f.calls, len(f.dlq.published))
	}
	h := f.dlq.published[0].Headers
	if h["dlq.reason"] != "retries_exhausted" || h["dlq.attempts"] != "3" || h["dlq.error"] != "timeout" {
		t.Errorf("headers = %v", h)
	}
}

func TestFailedDLQPublishIsReturnedSoTheOffsetIsNotCommitted(t *testing.T) {
	f := newRetryFixture()
	f.dlq.err = errors.New("broker down")
	_, err := f.process(f.handler(errPermanent), orderMsg)
	if err == nil || !errors.Is(err, f.dlq.err) {
		t.Fatalf("err = %v, want it to wrap the DLQ publish error", err)
	}
}

func TestCancelledContextStopsRetryingWithoutDeadLettering(t *testing.T) {
	f := newRetryFixture()
	inner := func(context.Context, messaging.Message) error { f.calls++; return errors.New("timeout") }
	h := messaging.NewRetryHandler(inner, messaging.RetryConfig{
		DLQ: f.dlq, DLQTopic: "order.events.dlq",
		Sleep: func(context.Context, time.Duration) error { return context.Canceled },
	}, messaging.WithTracerProvider(f.tp))

	err := h(context.Background(), orderMsg)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if f.calls != 1 || len(f.dlq.published) != 0 {
		t.Errorf("calls = %d, dead-lettered = %d; want 1, 0", f.calls, len(f.dlq.published))
	}
}

func equalDurations(a, b []time.Duration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
