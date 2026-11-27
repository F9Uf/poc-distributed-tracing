// Package httpinventory is the driven adapter that implements order.InventoryPort
// over HTTP. Outgoing requests use an otelhttp transport, so client spans are
// created and W3C trace context and baggage are injected.
package httpinventory

import (
	"bytes"
	"context"
	"encoding/json"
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

// Client calls inventory-service.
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

// New returns a Client for the inventory-service at baseURL.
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
			Timeout:   2 * time.Second,
			Transport: otelhttp.NewTransport(http.DefaultTransport, tOpts...),
		},
	}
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
	buf, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(buf))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("inventory %s: %w", path, err)
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)

	switch {
	case res.StatusCode >= 200 && res.StatusCode < 300:
		return nil
	case res.StatusCode == http.StatusConflict:
		return order.ErrOutOfStock
	default:
		return fmt.Errorf("inventory %s: unexpected status %d", path, res.StatusCode)
	}
}
