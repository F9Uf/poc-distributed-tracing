// Package httpinventory is the driven adapter that implements order.InventoryPort
// over HTTP. Outgoing requests use an otelhttp transport, so client spans are
// created and W3C trace context and baggage are injected. Each port call also
// runs in an adapter span ("httpinventory.Reserve", "httpinventory.Release")
// that parents the HTTP client span.
package httpinventory

import (
	"context"
	"fmt"
	"net/http"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpclient"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/tracing"
)

const instrumentationName = tracing.ModulePath + "internal/order/httpinventory"

// Client calls inventory-service. It sets no timeout of its own: callers bound
// calls with the request context.
type Client struct {
	http   *httpclient.Client
	tracer trace.Tracer
}

var _ order.InventoryPort = (*Client)(nil)

// Option configures a Client.
type Option = httpclient.Option

// WithTracerProvider overrides the global tracer provider (tests).
var WithTracerProvider = httpclient.WithTracerProvider

// WithPropagator overrides the global propagator (tests).
var WithPropagator = httpclient.WithPropagator

// New returns a Client for the inventory-service at baseURL.
func New(baseURL string, opts ...Option) *Client {
	h := httpclient.New(baseURL, opts...)
	return &Client{http: h, tracer: h.Tracer(instrumentationName)}
}

// Reserve calls POST /inventory/reserve. 409 maps to order.ErrOutOfStock.
func (c *Client) Reserve(ctx context.Context, orderID, sku string, quantity int) (err error) {
	ctx, span := c.tracer.Start(ctx, "httpinventory.Reserve", trace.WithAttributes(
		attribute.String("order.id", orderID), attribute.String("item.sku", sku), attribute.Int("item.quantity", quantity)))
	defer func() { tracing.End(span, err) }()
	return c.post(ctx, "/inventory/reserve", map[string]any{
		"order_id": orderID, "sku": sku, "quantity": quantity,
	})
}

// Release calls POST /inventory/release.
func (c *Client) Release(ctx context.Context, orderID string) (err error) {
	ctx, span := c.tracer.Start(ctx, "httpinventory.Release", trace.WithAttributes(attribute.String("order.id", orderID)))
	defer func() { tracing.End(span, err) }()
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
