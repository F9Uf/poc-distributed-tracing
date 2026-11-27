package messaging

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Dead-letter headers added to a message published to the DLQ, next to the
// original headers.
const (
	HeaderDLQReason              = "dlq.reason"   // ReasonNonRetryable or ReasonRetriesExhausted
	HeaderDLQError               = "dlq.error"    // the last handler error
	HeaderDLQAttempts            = "dlq.attempts" // how many attempts were made
	HeaderDLQOriginalTopic       = "dlq.original.topic"
	HeaderDLQOriginalTraceparent = "dlq.original.traceparent"
)

// Values of HeaderDLQReason.
const (
	ReasonNonRetryable     = "non_retryable"
	ReasonRetriesExhausted = "retries_exhausted"
)

// attemptKey is the attribute carrying the 1-based attempt number.
const attemptKey = attribute.Key("messaging.process.attempt")

// RetryConfig configures NewRetryHandler.
type RetryConfig struct {
	// MaxAttempts is the total number of attempts for a transient error,
	// including the first one. Default 3.
	MaxAttempts int
	// Backoff is the gap after the first failed attempt; it doubles after each
	// further failure (200ms, 400ms, 800ms, ...). Only MaxAttempts-1 gaps are
	// ever waited: with the default 3 attempts that is 200ms then 400ms, and
	// the third failure goes to the DLQ without waiting. Default 200ms.
	Backoff time.Duration
	// Permanent reports whether an error can never succeed on retry (e.g. a
	// constraint violation or an undecodable event). Such errors skip the
	// retries and go straight to the DLQ. Nil means every error is transient.
	Permanent func(error) bool
	// DLQ publishes dead letters. Pass the traced Publisher so the DLQ hop is
	// a PRODUCER span in the same trace.
	DLQ Publisher
	// DLQTopic is where dead letters go.
	DLQTopic string
	// Sleep waits d or until ctx is done (returning ctx.Err()). Tests replace
	// it; the default uses a timer.
	Sleep func(ctx context.Context, d time.Duration) error
}

// NewRetryHandler wraps h with error classification, retries and
// dead-lettering. Each attempt runs in its own span ("attempt N", a child of
// the span in the handler context, normally the consumer span), marked as an
// error when it fails. A permanent error is dead-lettered at once; a
// transient one is retried with exponential backoff and dead-lettered when
// every attempt failed. A dead-lettered message counts as handled (nil is
// returned, so the transport commits its offset) but the consumer span is
// marked as an error. The returned handler fails only when the DLQ publish
// fails or ctx ends; the transport must then not commit the offset.
func NewRetryHandler(h Handler, cfg RetryConfig, opts ...Option) Handler {
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3
	}
	if cfg.Backoff <= 0 {
		cfg.Backoff = 200 * time.Millisecond
	}
	if cfg.Permanent == nil {
		cfg.Permanent = func(error) bool { return false }
	}
	if cfg.Sleep == nil {
		cfg.Sleep = sleep
	}
	tracer := newConfig(opts).tp.Tracer(instrumentationName)

	return func(ctx context.Context, msg Message) error {
		gap := cfg.Backoff
		for attempt := 1; ; attempt++ {
			err := runAttempt(ctx, tracer, attempt, h, msg)
			if err == nil {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			reason := ""
			switch {
			case cfg.Permanent(err):
				reason = ReasonNonRetryable
			case attempt >= cfg.MaxAttempts:
				reason = ReasonRetriesExhausted
			}
			if reason != "" {
				return deadLetter(ctx, cfg, msg, reason, attempt, err)
			}
			if err := cfg.Sleep(ctx, gap); err != nil {
				return err
			}
			gap *= 2
		}
	}
}

func runAttempt(ctx context.Context, tracer trace.Tracer, n int, h Handler, msg Message) error {
	ctx, span := tracer.Start(ctx, "attempt "+strconv.Itoa(n), trace.WithAttributes(attemptKey.Int(n)))
	defer span.End()
	err := h(ctx, msg)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

func deadLetter(ctx context.Context, cfg RetryConfig, msg Message, reason string, attempts int, cause error) error {
	// The message was not processed: show it on the consumer span.
	consumer := trace.SpanFromContext(ctx)
	consumer.RecordError(cause)
	consumer.SetStatus(codes.Error, "dead-lettered ("+reason+"): "+cause.Error())
	consumer.SetAttributes(attribute.String("messaging.dlq.reason", reason), attemptKey.Int(attempts))

	headers := maps.Clone(msg.Headers)
	if headers == nil {
		headers = map[string]string{}
	}
	if tp, ok := headers["traceparent"]; ok {
		headers[HeaderDLQOriginalTraceparent] = tp
	}
	// The DLQ publisher injects the current trace context.
	delete(headers, "traceparent")
	delete(headers, "tracestate")
	headers[HeaderDLQReason] = reason
	headers[HeaderDLQError] = cause.Error()
	headers[HeaderDLQAttempts] = strconv.Itoa(attempts)
	headers[HeaderDLQOriginalTopic] = msg.Topic

	dl := Message{Topic: cfg.DLQTopic, Key: msg.Key, Value: msg.Value, Headers: headers}
	if err := cfg.DLQ.Publish(ctx, dl); err != nil {
		return fmt.Errorf("dead-letter to %s: %w (handler error: %v)", cfg.DLQTopic, err, cause)
	}
	slog.WarnContext(ctx, "message dead-lettered", "topic", msg.Topic, "key", msg.Key,
		"dlq_topic", cfg.DLQTopic, "reason", reason, "attempts", attempts, "error", cause)
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
