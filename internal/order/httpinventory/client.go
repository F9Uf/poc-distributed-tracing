// Package httpinventory is the driven adapter that implements order.InventoryPort
// over HTTP. Outgoing requests use an otelhttp transport, so client spans are
// created and W3C trace context and baggage are injected.
package httpinventory

import (
	"context"
	"fmt"
	"net/http"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpclient"
)

// Client calls inventory-service. It sets no timeout of its own: callers bound
// calls with the request context.
type Client struct{ http *httpclient.Client }

// Option configures a Client.
type Option = httpclient.Option

// WithTracerProvider overrides the global tracer provider (tests).
var WithTracerProvider = httpclient.WithTracerProvider

// WithPropagator overrides the global propagator (tests).
var WithPropagator = httpclient.WithPropagator

// New returns a Client for the inventory-service at baseURL.
func New(baseURL string, opts ...Option) *Client {
	return &Client{http: httpclient.New(baseURL, opts...)}
}

// Reserve calls POST /inventory/reserve. 409 maps to order.ErrOutOfStock.
func (c *Client) Reserve(ctx context.Context, orderID, sku string, quantity int) error {
	return c.post(ctx, "/inventory/reserve", map[string]any{
		"order_id": orderID, "sku": sku, "quantity": quantity,
	})
}

// Release calls POST /inventory/release.
func (c *Client) Release(ctx context.Context, orderID string) error {
	return c.post(ctx, "/inventory/release", map[string]any{"order_id": orderID})
}

func (c *Client) post(ctx context.Context, path string, body any) error {
	status, err := c.http.PostJSON(ctx, path, body)
	if err != nil {
		return fmt.Errorf("inventory %s: %w", path, err)
	}
	switch {
	case status >= 200 && status < 300:
		return nil
	case status == http.StatusConflict:
		return order.ErrOutOfStock
	default:
		return fmt.Errorf("inventory %s: unexpected status %d", path, status)
	}
}
