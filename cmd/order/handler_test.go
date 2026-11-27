package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
)

// fakeInventory is a stub InventoryPort; reserveErr simulates downstream results.
type fakeInventory struct {
	reserveErr error
}

func (f *fakeInventory) Reserve(ctx context.Context, _, _ string, _ int) error {
	return f.reserveErr
}

func (f *fakeInventory) Release(context.Context, string) error { return nil }

func newTestServer(t *testing.T) (http.Handler, *tracetest.SpanRecorder) {
	t.Helper()
	srv, rec, _ := newTestServerWith(t, &fakeInventory{})
	return srv, rec
}

func newTestServerWith(t *testing.T, inv order.InventoryPort) (http.Handler, *tracetest.SpanRecorder, order.InventoryPort) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(t.Context()) })
	return newRouter(order.NewService(inv), tp), rec, inv
}

func TestPostOrdersOutOfStockReturns409WithOrderAndTraceID(t *testing.T) {
	srv, _, _ := newTestServerWith(t, &fakeInventory{reserveErr: order.ErrOutOfStock})

	req := httptest.NewRequest(http.MethodPost, "/orders",
		strings.NewReader(`{"customer_id":"cust-1","item_sku":"SKU-RARE","quantity":2,"amount":10}`))
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	srv.ServeHTTP(res, req)

	if res.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409; body=%s", res.Code, res.Body)
	}
	var body struct {
		Error   string `json:"error"`
		OrderID string `json:"order_id"`
		TraceID string `json:"trace_id"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.Error != "out of stock" || body.OrderID == "" || body.TraceID == "" {
		t.Errorf("body = %+v, want error, order_id and trace_id", body)
	}
}

func TestPostOrdersReturnsConfirmedOrderWithTraceContext(t *testing.T) {
	srv, rec := newTestServer(t)

	req := httptest.NewRequest(http.MethodPost, "/orders",
		strings.NewReader(`{"customer_id":"cust-1","item_sku":"SKU-001","quantity":1,"amount":42.5}`))
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	srv.ServeHTTP(res, req)

	if res.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body=%s", res.Code, res.Body)
	}
	var body struct {
		OrderID string `json:"order_id"`
		Status  string `json:"status"`
		TraceID string `json:"trace_id"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.OrderID == "" || body.Status != "CONFIRMED" {
		t.Errorf("body = %+v, want order_id and status CONFIRMED", body)
	}

	// traceparent response header carries the same trace as the body.
	ctx := propagation.TraceContext{}.Extract(t.Context(), propagation.HeaderCarrier(res.Header()))
	headerTrace := trace.SpanContextFromContext(ctx).TraceID().String()
	if res.Header().Get("traceparent") == "" || headerTrace != body.TraceID {
		t.Errorf("traceparent %q does not match body trace_id %q", res.Header().Get("traceparent"), body.TraceID)
	}

	// One SERVER span named by route template, in that trace.
	spans := rec.Ended()
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	s := spans[0]
	if s.Name() != "POST /orders" || s.SpanKind() != trace.SpanKindServer {
		t.Errorf("span = %q kind %v, want \"POST /orders\" SERVER", s.Name(), s.SpanKind())
	}
	if s.SpanContext().TraceID().String() != body.TraceID {
		t.Errorf("span trace %s != body trace_id %s", s.SpanContext().TraceID(), body.TraceID)
	}
}

func TestPostOrdersContinuesIncomingTrace(t *testing.T) {
	srv, _ := newTestServer(t)
	const incomingTrace = "4bf92f3577b34da6a3ce929d0e0e4736"

	req := httptest.NewRequest(http.MethodPost, "/orders",
		strings.NewReader(`{"customer_id":"cust-1","item_sku":"SKU-001","quantity":1,"amount":1}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("traceparent", "00-"+incomingTrace+"-00f067aa0ba902b7-01")
	res := httptest.NewRecorder()
	srv.ServeHTTP(res, req)

	if !strings.Contains(res.Body.String(), incomingTrace) {
		t.Errorf("body %s does not carry incoming trace %s", res.Body, incomingTrace)
	}
}

func TestHealthzProducesNoSpans(t *testing.T) {
	srv, rec := newTestServer(t)

	res := httptest.NewRecorder()
	srv.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if res.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", res.Code)
	}
	if n := len(rec.Ended()); n != 0 {
		t.Errorf("got %d spans for /healthz, want 0", n)
	}
}
