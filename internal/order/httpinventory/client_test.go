package httpinventory_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
	"github.com/F9Uf/poc-distributed-tracing/internal/order/httpinventory"
)

func setup(t *testing.T, status int) (*httpinventory.Client, *httptest.Server, *http.Request) {
	t.Helper()
	var got *http.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Clone(r.Context())
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(tracetest.NewSpanRecorder()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return httpinventory.New(srv.URL, httpinventory.WithTracerProvider(tp),
		httpinventory.WithPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))), srv, got
}

func TestReserveSucceedsOn200(t *testing.T) {
	c, _, _ := setup(t, http.StatusOK)
	if err := c.Reserve(context.Background(), "o-1", "SKU-001", 2); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
}

func TestReserveMapsConflictToOutOfStock(t *testing.T) {
	c, _, _ := setup(t, http.StatusConflict)
	err := c.Reserve(context.Background(), "o-1", "SKU-RARE", 2)
	if !errors.Is(err, order.ErrOutOfStock) {
		t.Fatalf("err = %v, want order.ErrOutOfStock", err)
	}
}

func TestReserveUnexpectedStatusIsError(t *testing.T) {
	c, _, _ := setup(t, http.StatusInternalServerError)
	if err := c.Reserve(context.Background(), "o-1", "SKU-001", 1); err == nil || errors.Is(err, order.ErrOutOfStock) {
		t.Fatalf("err = %v, want a generic error", err)
	}
}

func TestReserveSendsBaggageAndTraceContext(t *testing.T) {
	var gotBaggage, gotTraceparent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBaggage = r.Header.Get("baggage")
		gotTraceparent = r.Header.Get("traceparent")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(tracetest.NewSpanRecorder()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	c := httpinventory.New(srv.URL, httpinventory.WithTracerProvider(tp),
		httpinventory.WithPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})))

	m, _ := baggage.NewMemberRaw("customer.id", "cust-1")
	b, _ := baggage.New(m)
	ctx := baggage.ContextWithBaggage(context.Background(), b)
	ctx, span := tp.Tracer("test").Start(ctx, "parent")
	defer span.End()

	if err := c.Reserve(ctx, "o-1", "SKU-001", 1); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if gotTraceparent == "" {
		t.Error("traceparent header not sent")
	}
	if gotBaggage == "" || !contains(gotBaggage, "customer.id=cust-1") {
		t.Errorf("baggage header = %q, want customer.id=cust-1", gotBaggage)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestReserveSpanParentsHTTPClientSpanAndRecordsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
	}))
	t.Cleanup(srv.Close)
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	c := httpinventory.New(srv.URL, httpinventory.WithTracerProvider(tp))

	_ = c.Reserve(context.Background(), "o-1", "SKU-RARE", 2)

	var adapter, client sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		switch s.Name() {
		case "httpinventory.Reserve":
			adapter = s
		case "HTTP POST":
			client = s
		}
	}
	if adapter == nil || client == nil {
		t.Fatalf("spans = %v, want httpinventory.Reserve and HTTP POST", rec.Ended())
	}
	if client.Parent().SpanID() != adapter.SpanContext().SpanID() {
		t.Error("HTTP POST is not a child of httpinventory.Reserve")
	}
	if adapter.Status().Code != codes.Error {
		t.Errorf("adapter status = %v, want Error", adapter.Status().Code)
	}
}
