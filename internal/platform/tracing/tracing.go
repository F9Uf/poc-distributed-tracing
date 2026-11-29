// Package tracing holds the small span helpers every layer (domain services,
// repositories, outbound adapters) uses to record its own span, so a trace
// shows handler -> service -> adapter -> transport, not just the edges.
package tracing

import (
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// ModulePath prefixes the instrumentation scope of every adapter tracer.
const ModulePath = "github.com/F9Uf/poc-distributed-tracing/"

// Tracer returns a tracer named scope from tp, or from the global provider
// when tp is nil. The global provider is resolved lazily by otel, so adapters
// built before telemetry.Setup still export spans.
func Tracer(tp trace.TracerProvider, scope string) trace.Tracer {
	if tp == nil {
		return otel.Tracer(scope)
	}
	return tp.Tracer(scope)
}

// End records err on span (as an exception event and Error status) when it is
// non-nil, then ends the span. Use it as: defer func() { tracing.End(span, err) }().
func End(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}
