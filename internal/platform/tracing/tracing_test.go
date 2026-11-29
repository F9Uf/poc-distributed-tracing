package tracing_test

import (
	"context"
	"errors"
	"testing"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/tracing"
)

func TestEndRecordsErrorAndEnds(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tr := tracing.Tracer(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)), "test")

	_, ok := tr.Start(context.Background(), "ok")
	tracing.End(ok, nil)
	_, bad := tr.Start(context.Background(), "bad")
	tracing.End(bad, errors.New("boom"))

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("ended spans = %d, want 2", len(spans))
	}
	if got := spans[0].Status().Code; got != codes.Unset {
		t.Errorf("ok span status = %v, want Unset", got)
	}
	if got := spans[1].Status(); got.Code != codes.Error || got.Description != "boom" {
		t.Errorf("bad span status = %+v, want Error/boom", got)
	}
	if len(spans[1].Events()) != 1 || spans[1].Events()[0].Name != "exception" {
		t.Errorf("bad span events = %v, want one exception", spans[1].Events())
	}
}
