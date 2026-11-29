package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/F9Uf/poc-distributed-tracing/internal/inventory"
	"github.com/F9Uf/poc-distributed-tracing/internal/inventory/memstock"
)

func newTestServer(t *testing.T) (http.Handler, *tracetest.SpanRecorder) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(t.Context()) })
	svc := inventory.NewService(
		memstock.New(map[string]int{"SKU-001": 1000, "SKU-RARE": 1}, memstock.WithTracerProvider(tp)),
		tp.Tracer(serviceName),
	)
	return newRouter(svc, tp), rec
}

func post(t *testing.T, srv http.Handler, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	srv.ServeHTTP(res, req)
	return res
}

func TestReserveReturns200WhenStockAvailable(t *testing.T) {
	srv, _ := newTestServer(t)
	res := post(t, srv, "/inventory/reserve", `{"order_id":"o-1","sku":"SKU-001","quantity":2}`)
	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", res.Code, res.Body)
	}
}

func TestReserveReturns409AndMarksSpanErrorWhenOutOfStock(t *testing.T) {
	srv, rec := newTestServer(t)
	res := post(t, srv, "/inventory/reserve", `{"order_id":"o-1","sku":"SKU-RARE","quantity":2}`)
	if res.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409; body=%s", res.Code, res.Body)
	}
	var body struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil || body.Error != "out of stock" {
		t.Errorf("body = %s, want error \"out of stock\"", res.Body)
	}
	server := spanNamed(t, rec, "POST /inventory/reserve")
	svc := spanNamed(t, rec, "reserve stock")
	repo := spanNamed(t, rec, "memstock.Take")
	assertChild(t, svc, server)
	assertChild(t, repo, svc)
	for _, s := range []sdktrace.ReadOnlySpan{server, svc, repo} {
		if s.Status().Code != codes.Error {
			t.Errorf("%s status = %v, want Error", s.Name(), s.Status().Code)
		}
	}
}

func TestReleaseTracesEveryLayer(t *testing.T) {
	srv, rec := newTestServer(t)
	post(t, srv, "/inventory/release", `{"order_id":"o-1"}`)
	server := spanNamed(t, rec, "POST /inventory/release")
	svc := spanNamed(t, rec, "release stock")
	assertChild(t, svc, server)
	assertChild(t, spanNamed(t, rec, "memstock.Return"), svc)
}

func spanNamed(t *testing.T, rec *tracetest.SpanRecorder, name string) sdktrace.ReadOnlySpan {
	t.Helper()
	for _, s := range rec.Ended() {
		if s.Name() == name {
			return s
		}
	}
	t.Fatalf("no span named %q", name)
	return nil
}

func assertChild(t *testing.T, child, parent sdktrace.ReadOnlySpan) {
	t.Helper()
	if child.Parent().SpanID() != parent.SpanContext().SpanID() {
		t.Errorf("%q parent = %s, want %q (%s)", child.Name(), child.Parent().SpanID(), parent.Name(), parent.SpanContext().SpanID())
	}
}

func TestReleaseReturns200(t *testing.T) {
	srv, _ := newTestServer(t)
	post(t, srv, "/inventory/reserve", `{"order_id":"o-1","sku":"SKU-RARE","quantity":1}`)
	res := post(t, srv, "/inventory/release", `{"order_id":"o-1"}`)
	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.Code)
	}
}

func TestHealthzProducesNoSpans(t *testing.T) {
	srv, rec := newTestServer(t)
	res := httptest.NewRecorder()
	srv.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if res.Code != http.StatusOK || len(rec.Ended()) != 0 {
		t.Errorf("healthz status=%d spans=%d, want 200 and 0", res.Code, len(rec.Ended()))
	}
}

func TestReserveRecordsCustomerIDFromBaggageOnSpan(t *testing.T) {
	srv, rec := newTestServer(t)
	req := httptest.NewRequest(http.MethodPost, "/inventory/reserve",
		strings.NewReader(`{"order_id":"o-1","sku":"SKU-001","quantity":1}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("baggage", "customer.id=cust-77")
	srv.ServeHTTP(httptest.NewRecorder(), req)

	server := spanNamed(t, rec, "POST /inventory/reserve")
	for _, a := range server.Attributes() {
		if string(a.Key) == "customer.id" && a.Value.AsString() == "cust-77" {
			return
		}
	}
	t.Fatalf("span attributes %v lack customer.id=cust-77", server.Attributes())
}
