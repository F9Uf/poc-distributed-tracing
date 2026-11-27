// Package kafka selects the Kafka transport by configuration and wraps it in
// the tracing decorator. Adding a client means writing an adapter package and
// one case below; services only see messaging.Publisher / Subscriber.
package kafka

import (
	"fmt"
	"os"
	"strings"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging/franzgo"
)

// ClientFranzgo is the franz-go adapter.
const ClientFranzgo = "franzgo"

// Config chooses and configures the transport.
type Config struct {
	Client  string   // KAFKA_CLIENT, default franzgo
	Brokers []string // KAFKA_BROKERS, comma separated, default localhost:9092
}

// ConfigFromEnv reads KAFKA_CLIENT and KAFKA_BROKERS.
func ConfigFromEnv() Config {
	c := Config{Client: os.Getenv("KAFKA_CLIENT"), Brokers: []string{"localhost:9092"}}
	if c.Client == "" {
		c.Client = ClientFranzgo
	}
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		c.Brokers = strings.Split(b, ",")
	}
	return c
}

// NewPublisher returns a traced Publisher for the configured client.
func NewPublisher(cfg Config, opts ...messaging.Option) (messaging.Publisher, error) {
	switch cfg.Client {
	case ClientFranzgo:
		p, err := franzgo.NewPublisher(cfg.Brokers)
		if err != nil {
			return nil, err
		}
		return messaging.NewTracingPublisher(p, opts...), nil
	default:
		return nil, fmt.Errorf("unknown KAFKA_CLIENT %q", cfg.Client)
	}
}

// NewSubscriber returns a traced Subscriber in consumer group group.
func NewSubscriber(cfg Config, group string, opts ...messaging.Option) (messaging.Subscriber, error) {
	opts = append([]messaging.Option{messaging.WithConsumerGroup(group)}, opts...)
	switch cfg.Client {
	case ClientFranzgo:
		return messaging.NewTracingSubscriber(franzgo.NewSubscriber(cfg.Brokers, group), opts...), nil
	default:
		return nil, fmt.Errorf("unknown KAFKA_CLIENT %q", cfg.Client)
	}
}
