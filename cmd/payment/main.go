// Command payment runs payment-service, which approves or declines charges.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"

	"github.com/F9Uf/poc-distributed-tracing/internal/payment"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/env"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpserver"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/telemetry"
)

const serviceName = "payment-service"

// slowDelay is how long a charge for payment.SlowCustomerID takes.
const slowDelay = 5 * time.Second

var version = "dev" // set with -ldflags "-X main.version=..."

func main() {
	if err := run(); err != nil {
		slog.Error("payment-service failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdown, err := telemetry.Setup(ctx, serviceName, version)
	if err != nil {
		return err
	}
	defer func() {
		// Flush pending spans/logs; ctx is already cancelled here, so use a fresh one.
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdown(flushCtx); err != nil {
			slog.Error("telemetry shutdown", "error", err)
		}
	}()

	addr := ":" + env.Or("PORT", "8082")
	slog.Info("starting", "service", serviceName, "addr", addr)
	err = httpserver.Run(ctx, newRouter(payment.NewService(slowDelay, otel.Tracer(serviceName)), nil), addr)
	slog.Info("stopped, flushing telemetry", "service", serviceName)
	return err
}
