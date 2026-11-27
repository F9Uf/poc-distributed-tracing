// Command order runs order-service, the public entry point of the checkout flow.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
	"github.com/F9Uf/poc-distributed-tracing/internal/order/httpinventory"
	"github.com/F9Uf/poc-distributed-tracing/internal/order/httppayment"
	"github.com/F9Uf/poc-distributed-tracing/internal/order/kafkaevents"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpserver"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging/kafka"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/telemetry"
)

const serviceName = "order-service"

var version = "dev" // set with -ldflags "-X main.version=..."

func main() {
	if err := run(); err != nil {
		slog.Error("order-service failed", "error", err)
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

	addr := ":" + envOr("PORT", "8080")
	slog.Info("starting", "service", serviceName, "addr", addr)
	inventory := httpinventory.New(envOr("INVENTORY_URL", "http://localhost:8081"))
	payment := httppayment.New(envOr("PAYMENT_URL", "http://localhost:8082"))
	publisher, err := kafka.NewPublisher(kafka.ConfigFromEnv())
	if err != nil {
		return err
	}
	defer publisher.Close()
	events := kafkaevents.New(publisher, envOr("ORDER_EVENTS_TOPIC", "order.events"))
	svc := order.NewService(inventory, payment, events, otel.Tracer(serviceName))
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
