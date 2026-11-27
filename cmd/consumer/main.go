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
	"github.com/F9Uf/poc-distributed-tracing/internal/consumer/flaky"
	"github.com/F9Uf/poc-distributed-tracing/internal/consumer/postgres"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging/kafka"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/telemetry"
)

const (
	serviceName   = "order-consumer"
	flakyCustomer = "cust-flaky"
)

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

	pg, err := postgres.Open(ctx, envOr("DATABASE_URL", "postgres://orders:orders@localhost:5432/orders"))
	if err != nil {
		return err
	}
	defer pg.Close()
	// Demo: cust-flaky saves fail transiently on attempts 1-2, succeed on 3.
	repo := flaky.New(pg, flakyCustomer, 2)

	kcfg := kafka.ConfigFromEnv()
	dlq, err := kafka.NewPublisher(kcfg) // traced: the DLQ hop stays in the trace
	if err != nil {
		return err
	}
	defer dlq.Close()

	sub, err := kafka.NewSubscriber(kcfg, envOr("CONSUMER_GROUP", serviceName))
	if err != nil {
		return err
	}
	defer sub.Close()

	topic := envOr("ORDER_EVENTS_TOPIC", "order.events")
	dlqTopic := envOr("ORDER_EVENTS_DLQ_TOPIC", "order.events.dlq")
	h := messaging.NewRetryHandler(newHandler(consumer.NewService(repo)), messaging.RetryConfig{
		MaxAttempts: 3,                      // gaps 200ms, 400ms; the 3rd failure is dead-lettered
		Backoff:     200 * time.Millisecond, // doubles after each failed attempt
		Permanent:   consumer.IsPermanent,
		DLQ:         dlq,
		DLQTopic:    dlqTopic,
	})
	slog.Info("starting", "service", serviceName, "topic", topic, "dlq_topic", dlqTopic)
	// Subscribe fails only if a message could not be dead-lettered; its offset
	// is then left uncommitted and the process exits non-zero, so the
	// container restarts and the message is redelivered.
	err = sub.Subscribe(ctx, topic, h)
	slog.Info("stopped, closing subscriber and pool, flushing telemetry", "service", serviceName)
	return err
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
