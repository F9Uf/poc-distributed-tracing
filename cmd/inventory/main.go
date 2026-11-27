// Command inventory runs inventory-service, which reserves and releases stock for orders.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/F9Uf/poc-distributed-tracing/internal/inventory"
	"github.com/F9Uf/poc-distributed-tracing/internal/inventory/memstock"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpserver"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/telemetry"
)

const serviceName = "inventory-service"

var version = "dev" // set with -ldflags "-X main.version=..."

func main() {
	if err := run(); err != nil {
		slog.Error("inventory-service failed", "error", err)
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

	svc := inventory.NewService(memstock.New(map[string]int{
		"SKU-001":  1000, // ample stock
		"SKU-RARE": 1,    // out of stock after one unit
	}))
	addr := ":" + envOr("PORT", "8081")
	slog.Info("starting", "service", serviceName, "addr", addr)
	err = httpserver.Run(ctx, newRouter(svc, nil), addr)
	slog.Info("stopped, flushing telemetry", "service", serviceName)
	return err
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
