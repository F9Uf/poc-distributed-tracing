package httpserver_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v5"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpserver"
)

func TestAnnotateCustomerReadsIncomingBaggageIntoSpanAttribute(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	e := httpserver.New(tp)
	var got string
	e.GET("/x", func(c *echo.Context) error {
		got = httpserver.AnnotateCustomer(c.Request().Context())
		return c.NoContent(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("baggage", "customer.id=cust-42")
	e.ServeHTTP(httptest.NewRecorder(), req)

	if got != "cust-42" {
		t.Fatalf("customer id = %q, want cust-42", got)
	}
	spans := rec.Ended()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	if !hasAttr(spans[0].Attributes(), "customer.id", "cust-42") {
		t.Fatalf("span attributes %v lack customer.id=cust-42", spans[0].Attributes())
	}
}

func TestAnnotateCustomerWithoutBaggageReturnsEmpty(t *testing.T) {
	if got := httpserver.AnnotateCustomer(context.Background()); got != "" {
		t.Fatalf("got %q, want empty", got)
	}
}

func TestMarkSpanErrorSetsErrorStatus(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	ctx, span := tp.Tracer("t").Start(context.Background(), "s")
	httpserver.MarkSpanError(ctx, errors.New("boom"))
	span.End()
	if s := rec.Ended()[0].Status(); s.Code != 1 && s.Description != "boom" {
		t.Fatalf("status = %+v", s)
	}
}

func hasAttr(attrs []attribute.KeyValue, k, v string) bool {
	for _, a := range attrs {
		if string(a.Key) == k && a.Value.AsString() == v {
			return true
		}
	}
	return false
}
