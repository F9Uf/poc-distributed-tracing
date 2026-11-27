// Package httpserver builds the Echo server every HTTP service shares:
// panic recovery, OpenTelemetry server spans named "<METHOD> <route>",
// an untraced GET /healthz, and graceful shutdown.
package httpserver

import (
	"context"
	"errors"
	"net/http"
	"time"

	echootel "github.com/labstack/echo-otel/v5"
	"github.com/labstack/echo/v5"
	"github.com/labstack/echo/v5/middleware"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/telemetry"
)

// HealthPath is excluded from tracing so health probes don't flood OpenSearch.
const HealthPath = "/healthz"

// New returns an Echo instance with tracing middleware and /healthz registered.
// A nil tp uses the global tracer provider (set by telemetry.Setup).
func New(tp trace.TracerProvider) *echo.Echo {
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	e := echo.New()
	e.Use(middleware.Recover())
	e.Use(echootel.NewMiddlewareWithConfig(echootel.Config{
		TracerProvider: tp,
		Propagators:    telemetry.Propagator(),
		Skipper:        func(c *echo.Context) bool { return c.Path() == HealthPath },
	}))
	e.GET(HealthPath, func(c *echo.Context) error { return c.String(http.StatusOK, "ok") })
	return e
}

// Run serves e on addr until ctx is cancelled, then drains in-flight requests.
func Run(ctx context.Context, e *echo.Echo, addr string) error {
	sc := echo.StartConfig{Address: addr, HideBanner: true, HidePort: true, GracefulTimeout: 5 * time.Second}
	if err := sc.Start(ctx, e); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
