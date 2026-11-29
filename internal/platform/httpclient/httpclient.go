// Package httpclient is a small traced JSON-over-HTTP client shared by the
// driven adapters. Requests go through an otelhttp transport, so client spans
// are created and W3C trace context and baggage are injected.
package httpclient

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/tracing"
)

// Client posts JSON to one base URL. It sets no timeout of its own: callers
// bound requests with the context.
type Client struct {
	baseURL string
	http    *http.Client
	tp      trace.TracerProvider // nil: global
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

// New returns a Client for baseURL.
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
		http:    &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport, tOpts...)},
		tp:      o.tp,
	}
}

// Tracer returns a tracer named scope from the provider this client was built
// with (WithTracerProvider, or the global one), so the adapter wrapping the
// client can record its own span around the HTTP client span.
func (c *Client) Tracer(scope string) trace.Tracer { return tracing.Tracer(c.tp, scope) }

// PostJSON sends body as JSON to path and returns the response status code.
// The response body is drained and discarded. A transport error (including a
// context deadline) is returned as is, so callers can classify it.
func (c *Client) PostJSON(ctx context.Context, path string, body any) (int, error) {
	buf, err := json.Marshal(body)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(buf))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
	return res.StatusCode, nil
}
