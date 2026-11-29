package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/F9Uf/poc-distributed-tracing/internal/payment"
)

func newTestServer(t *testing.T) (http.Handler, *tracetest.SpanRecorder) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(t.Context()) })
	return newRouter(payment.NewService(0, tp.Tracer(serviceName)), tp), rec
}

func charge(srv http.Handler, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/payments/charge", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	srv.ServeHTTP(res, req)
	return res
}

func TestChargeApprovedReturns200(t *testing.T) {
	srv, _ := newTestServer(t)
	res := charge(srv, `{"order_id":"o-1","customer_id":"cust-1","amount":42.5}`)
	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", res.Code, res.Body)
	}
}

func TestChargeOverLimitReturns402AndMarksSpanError(t *testing.T) {
	srv, rec := newTestServer(t)
	res := charge(srv, `{"order_id":"o-1","customer_id":"cust-1","amount":10001}`)
	if res.Code != http.StatusPaymentRequired {
		t.Fatalf("status = %d, want 402; body=%s", res.Code, res.Body)
	}
	if !strings.Contains(res.Body.String(), `"error":"payment declined"`) {
		t.Errorf("body = %s, want error payment declined", res.Body)
	}
	server := spanNamed(t, rec, "POST /payments/charge")
	svc := spanNamed(t, rec, "charge payment")
	if svc.Parent().SpanID() != server.SpanContext().SpanID() {
		t.Errorf("charge payment is not a child of the server span")
	}
	for _, s := range []sdktrace.ReadOnlySpan{server, svc} {
		if s.Status().Code != codes.Error {
			t.Errorf("%s status = %v, want Error", s.Name(), s.Status().Code)
		}
	}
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

func TestChargeRecordsCustomerIDFromBaggageOnSpan(t *testing.T) {
	srv, rec := newTestServer(t)
	req := httptest.NewRequest(http.MethodPost, "/payments/charge",
		strings.NewReader(`{"order_id":"o-1","customer_id":"cust-77","amount":5}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("baggage", "customer.id=cust-77")
	srv.ServeHTTP(httptest.NewRecorder(), req)

	server := spanNamed(t, rec, "POST /payments/charge")
	for _, a := range server.Attributes() {
		if string(a.Key) == "customer.id" && a.Value.AsString() == "cust-77" {
			return
		}
	}
	t.Fatalf("span attributes %v lack customer.id=cust-77", server.Attributes())
}
