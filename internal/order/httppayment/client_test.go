package httppayment_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
	"github.com/F9Uf/poc-distributed-tracing/internal/order/httppayment"
)

func newClient(t *testing.T, handler http.HandlerFunc) *httppayment.Client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(tracetest.NewSpanRecorder()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return httppayment.New(srv.URL, httppayment.WithTracerProvider(tp),
		httppayment.WithPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})))
}

func TestChargeSucceedsOn200AndSendsRequestBody(t *testing.T) {
	var got map[string]any
	c := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/payments/charge" || r.Method != http.MethodPost {
			t.Errorf("request = %s %s, want POST /payments/charge", r.Method, r.URL.Path)
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusOK)
	})

	if err := c.Charge(context.Background(), "o-1", "cust-1", 42.5); err != nil {
		t.Fatalf("Charge: %v", err)
	}
	if got["order_id"] != "o-1" || got["customer_id"] != "cust-1" || got["amount"] != 42.5 {
		t.Errorf("body = %v, want order_id, customer_id and amount", got)
	}
}

func TestChargeMapsPaymentRequiredToDeclined(t *testing.T) {
	c := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusPaymentRequired)
	})
	err := c.Charge(context.Background(), "o-1", "cust-1", 20000)
	if !errors.Is(err, order.ErrPaymentDeclined) {
		t.Fatalf("err = %v, want order.ErrPaymentDeclined", err)
	}
}

func TestChargeUnexpectedStatusIsGenericError(t *testing.T) {
	c := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusInternalServerError)
	})
	err := c.Charge(context.Background(), "o-1", "cust-1", 1)
	if err == nil || errors.Is(err, order.ErrPaymentDeclined) || errors.Is(err, order.ErrPaymentTimeout) {
		t.Fatalf("err = %v, want a generic error", err)
	}
}

func TestChargeDeadlineExceededMapsToTimeout(t *testing.T) {
	c := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := c.Charge(ctx, "o-1", "cust-slow", 1)
	if !errors.Is(err, order.ErrPaymentTimeout) {
		t.Fatalf("err = %v, want order.ErrPaymentTimeout", err)
	}
}
