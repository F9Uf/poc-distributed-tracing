// Command consumer runs order-consumer, which persists order events from
// Kafka into PostgreSQL.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/F9Uf/poc-distributed-tracing/internal/consumer"
	"github.com/F9Uf/poc-distributed-tracing/internal/consumer/postgres"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging/kafka"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/telemetry"
)

const serviceName = "order-consumer"

var version = "dev" // set with -ldflags "-X main.version=..."

func main() {
	if err := run(); err != nil {
		slog.Error("order-consumer failed", "error", err)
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
		// Runs last: flush pending spans/logs after the subscriber and pool closed.
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdown(flushCtx); err != nil {
			slog.Error("telemetry shutdown", "error", err)
		}
	}()

	repo, err := postgres.Open(ctx, envOr("DATABASE_URL", "postgres://orders:orders@localhost:5432/orders"))
	if err != nil {
		return err
	}
	defer repo.Close()

	sub, err := kafka.NewSubscriber(kafka.ConfigFromEnv(), envOr("CONSUMER_GROUP", serviceName))
	if err != nil {
		return err
	}
	defer sub.Close()

	topic := envOr("ORDER_EVENTS_TOPIC", "order.events")
	slog.Info("starting", "service", serviceName, "topic", topic)
	err = sub.Subscribe(ctx, topic, newHandler(consumer.NewService(repo)))
	slog.Info("stopped, closing subscriber and pool, flushing telemetry", "service", serviceName)
	return err
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
