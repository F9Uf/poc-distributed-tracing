// Package telemetry is the single OpenTelemetry setup shared by every service:
// OTLP/gRPC trace and log exporters, W3C TraceContext + Baggage propagation,
// AlwaysOn sampling, resource attributes, slog JSON logging with trace
// correlation, and a shutdown func that flushes pending spans and logs.
package telemetry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

// Propagator is the propagator every service uses: W3C TraceContext + Baggage.
func Propagator() propagation.TextMapPropagator {
	return propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
}

// Shutdown flushes and stops the providers. Call it once on exit.
type Shutdown func(context.Context) error

// Setup installs global tracer/logger providers, the propagator and the default
// slog logger. Exporters read OTEL_EXPORTER_OTLP_ENDPOINT / OTEL_EXPORTER_OTLP_INSECURE.
func Setup(ctx context.Context, serviceName, version string) (Shutdown, error) {
	res, err := resource.Merge(resource.Default(), resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(serviceName),
		semconv.ServiceVersion(version),
	))
	if err != nil {
		return nil, err
	}

	traceExp, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		// AlwaysOn for the demo; production would use ParentBased(TraceIDRatioBased(x)).
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithBatcher(traceExp),
	)

	logExp, err := otlploggrpc.New(ctx)
	if err != nil {
		return nil, errors.Join(err, tp.Shutdown(ctx))
	}
	lp := sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(logExp)),
	)

	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(Propagator())
	global.SetLoggerProvider(lp)

	stdout := newStdoutHandler(os.Stdout, slog.LevelInfo)
	otlp := otelslog.NewHandler(serviceName, otelslog.WithLoggerProvider(lp))
	slog.SetDefault(slog.New(fanout{stdout, otlp}))

	return func(ctx context.Context) error {
		// Tracer first so spans are flushed even if log shutdown fails.
		return errors.Join(tp.Shutdown(ctx), lp.Shutdown(ctx))
	}, nil
}

// newStdoutHandler writes JSON records to w, enriched with trace_id / span_id
// from the record's context.
func newStdoutHandler(w io.Writer, level slog.Level) slog.Handler {
	return &traceContextHandler{slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level})}
}

// traceContextHandler adds trace_id / span_id from ctx to each stdout record.
// Log with slog.*Context(ctx, ...) to get correlation.
type traceContextHandler struct{ slog.Handler }

func (h *traceContextHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
	}
	return h.Handler.Handle(ctx, r)
}

func (h *traceContextHandler) WithAttrs(a []slog.Attr) slog.Handler {
	return &traceContextHandler{h.Handler.WithAttrs(a)}
}

func (h *traceContextHandler) WithGroup(n string) slog.Handler {
	return &traceContextHandler{h.Handler.WithGroup(n)}
}
