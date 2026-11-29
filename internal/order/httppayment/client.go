// Package httppayment is the driven adapter that implements order.PaymentPort
// over HTTP. Outgoing requests use an otelhttp transport, so client spans are
// created and W3C trace context and baggage are injected.
package httppayment

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpclient"
)

// chargeTimeout bounds one payment call. The spec sets it at 2s.
const chargeTimeout = 2 * time.Second

// Client calls payment-service.
type Client struct{ http *httpclient.Client }

// Option configures a Client.
type Option = httpclient.Option

// WithTracerProvider overrides the global tracer provider (tests).
var WithTracerProvider = httpclient.WithTracerProvider

// WithPropagator overrides the global propagator (tests).
var WithPropagator = httpclient.WithPropagator

// New returns a Client for the payment-service at baseURL.
func New(baseURL string, opts ...Option) *Client {
	return &Client{http: httpclient.New(baseURL, opts...)}
}

// Charge calls POST /payments/charge. 402 maps to order.ErrPaymentDeclined and
// a missed deadline maps to order.ErrPaymentTimeout.
func (c *Client) Charge(ctx context.Context, orderID, customerID string, amount float64) error {
	ctx, cancel := context.WithTimeout(ctx, chargeTimeout)
	defer cancel()

	status, err := c.http.PostJSON(ctx, "/payments/charge", map[string]any{
		"order_id": orderID, "customer_id": customerID, "amount": amount,
	})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return order.ErrPaymentTimeout
		}
		return fmt.Errorf("payment /payments/charge: %w", err)
	}
	switch {
	case status >= 200 && status < 300:
		return nil
	case status == http.StatusPaymentRequired:
		return order.ErrPaymentDeclined
	default:
		return fmt.Errorf("payment /payments/charge: unexpected status %d", status)
	}
}
