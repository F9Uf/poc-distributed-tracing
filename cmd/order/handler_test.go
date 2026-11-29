package main

import (
	"context"
	"encoding/json"
	"errors"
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

// nopEvents discards order events.
type nopEvents struct{}

func (nopEvents) PublishOrderEvent(context.Context, order.Event) error { return nil }

// fakePayment is a stub PaymentPort; chargeErr simulates downstream results.
type fakePayment struct {
	chargeErr error
}

func (f *fakePayment) Charge(context.Context, string, string, float64) error {
	return f.chargeErr
}

func newTestServer(t *testing.T) (http.Handler, *tracetest.SpanRecorder) {
	t.Helper()
	srv, rec, _ := newTestServerWith(t, &fakeInventory{}, &fakePayment{})
	return srv, rec
}

func newTestServerWith(t *testing.T, inv order.InventoryPort, pay order.PaymentPort) (http.Handler, *tracetest.SpanRecorder, order.InventoryPort) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(t.Context()) })
	svc := order.NewService(inv, pay, nopEvents{}, tp.Tracer("order-service"))
	return newRouter(svc, tp), rec, inv
}

func postOrder(srv http.Handler, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	srv.ServeHTTP(res, req)
	return res
}

const validOrder = `{"customer_id":"cust-1","item_sku":"SKU-001","quantity":1,"amount":42.5}`

func TestPostOrdersOutOfStockReturns409WithOrderAndTraceID(t *testing.T) {
	srv, _, _ := newTestServerWith(t, &fakeInventory{reserveErr: order.ErrOutOfStock}, &fakePayment{})

	res := postOrder(srv, `{"customer_id":"cust-1","item_sku":"SKU-RARE","quantity":2,"amount":10}`)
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

func TestPostOrdersDeclinedReturns402WithOrderAndTraceID(t *testing.T) {
	srv, _, _ := newTestServerWith(t, &fakeInventory{}, &fakePayment{chargeErr: order.ErrPaymentDeclined})

	res := postOrder(srv, `{"customer_id":"cust-1","item_sku":"SKU-001","quantity":1,"amount":20000}`)
	if res.Code != http.StatusPaymentRequired {
		t.Fatalf("status = %d, want 402; body=%s", res.Code, res.Body)
	}
	assertErrorBody(t, res, "payment declined")
}

func TestPostOrdersPaymentTimeoutReturns504WithOrderAndTraceID(t *testing.T) {
	srv, _, _ := newTestServerWith(t, &fakeInventory{}, &fakePayment{chargeErr: order.ErrPaymentTimeout})

	res := postOrder(srv, `{"customer_id":"cust-slow","item_sku":"SKU-001","quantity":1,"amount":1}`)
	if res.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504; body=%s", res.Code, res.Body)
	}
	assertErrorBody(t, res, "payment timeout")
}

func assertErrorBody(t *testing.T, res *httptest.ResponseRecorder, wantError string) {
	t.Helper()
	var body struct {
		Error   string `json:"error"`
		OrderID string `json:"order_id"`
		TraceID string `json:"trace_id"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.Error != wantError || body.OrderID == "" || body.TraceID == "" {
		t.Errorf("body = %+v, want error %q with order_id and trace_id", body, wantError)
	}
}

func TestPostOrdersReturnsConfirmedOrderWithTraceContext(t *testing.T) {
	srv, rec := newTestServer(t)

	res := postOrder(srv, validOrder)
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
	server := spanNamed(rec, "POST /orders")
	if server == nil || server.SpanKind() != trace.SpanKindServer {
		t.Fatalf("no POST /orders SERVER span among %d spans", len(rec.Ended()))
	}
	if server.SpanContext().TraceID().String() != body.TraceID {
		t.Errorf("span trace %s != body trace_id %s", server.SpanContext().TraceID(), body.TraceID)
	}
	if spanNamed(rec, "place order") == nil {
		t.Error("missing explicit business span \"place order\"")
	}
}

func TestPostOrdersDeclinedRecordsCompensateSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(t.Context()) })
	svc := order.NewService(&fakeInventory{}, &fakePayment{chargeErr: order.ErrPaymentDeclined}, nopEvents{}, tp.Tracer("order-service"))
	srv := newRouter(svc, tp)

	postOrder(srv, validOrder)

	if spanNamed(rec, "compensate order") == nil {
		t.Error("missing explicit business span \"compensate order\"")
	}
}

func TestPostOrdersContinuesIncomingTrace(t *testing.T) {
	srv, _ := newTestServer(t)
	const incomingTrace = "4bf92f3577b34da6a3ce929d0e0e4736"

	req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(validOrder))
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

func spanNamed(rec *tracetest.SpanRecorder, name string) sdktrace.ReadOnlySpan {
	for _, s := range rec.Ended() {
		if s.Name() == name {
			return s
		}
	}
	return nil
}

func TestPostOrdersUnexpectedErrorDoesNotLeakInternalText(t *testing.T) {
	srv, _, _ := newTestServerWith(t, &fakeInventory{reserveErr: errors.New("dial tcp 10.0.0.7:5432: secret-internal-detail")}, &fakePayment{})

	res := postOrder(srv, validOrder)
	if res.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body=%s", res.Code, res.Body)
	}
	if strings.Contains(res.Body.String(), "secret-internal-detail") {
		t.Fatalf("body leaks internal error: %s", res.Body)
	}
	var body struct {
		Error   string `json:"error"`
		OrderID string `json:"order_id"`
		TraceID string `json:"trace_id"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Error != "internal error" || body.OrderID == "" || body.TraceID == "" {
		t.Fatalf("body = %s, want generic error with order_id and trace_id", res.Body)
	}
}
