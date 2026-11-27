// Package httppayment is the driven adapter that implements order.PaymentPort
// over HTTP. Outgoing requests use an otelhttp transport, so client spans are
// created and W3C trace context and baggage are injected.
package httppayment

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
)

// chargeTimeout bounds one payment call. The spec sets it at 2s.
const chargeTimeout = 2 * time.Second

// Client calls payment-service.
type Client struct {
	baseURL string
	http    *http.Client
}

// Option configures a Client.
type Option func(*options)

type options struct {
	tp         trace.TracerProvider
	propagator propagation.TextMapPropagator
}

// WithTracerProvider overrides the global tracer provider (tests).
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(o *options) { o.tp = tp }
}

// WithPropagator overrides the global propagator (tests).
func WithPropagator(p propagation.TextMapPropagator) Option {
	return func(o *options) { o.propagator = p }
}

// New returns a Client for the payment-service at baseURL.
func New(baseURL string, opts ...Option) *Client {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	var tOpts []otelhttp.Option
	if o.tp != nil {
		tOpts = append(tOpts, otelhttp.WithTracerProvider(o.tp))
	}
	if o.propagator != nil {
		tOpts = append(tOpts, otelhttp.WithPropagators(o.propagator))
	}
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		http: &http.Client{
			Transport: otelhttp.NewTransport(http.DefaultTransport, tOpts...),
		},
	}
}

// Charge calls POST /payments/charge. 402 maps to order.ErrPaymentDeclined and
// a missed deadline maps to order.ErrPaymentTimeout.
func (c *Client) Charge(ctx context.Context, orderID, customerID string, amount float64) error {
	ctx, cancel := context.WithTimeout(ctx, chargeTimeout)
	defer cancel()

	buf, err := json.Marshal(map[string]any{
		"order_id": orderID, "customer_id": customerID, "amount": amount,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/payments/charge", bytes.NewReader(buf))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return order.ErrPaymentTimeout
		}
		return fmt.Errorf("payment /payments/charge: %w", err)
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)

	switch {
	case res.StatusCode >= 200 && res.StatusCode < 300:
		return nil
	case res.StatusCode == http.StatusPaymentRequired:
		return order.ErrPaymentDeclined
	default:
		return fmt.Errorf("payment /payments/charge: unexpected status %d", res.StatusCode)
	}
}
