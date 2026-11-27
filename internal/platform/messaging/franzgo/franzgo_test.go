package franzgo_test

import (
	"os"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging/franzgo"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging/messagingtest"
)

// Runs the messaging contract against a real broker. Skipped unless
// KAFKA_TEST_BROKERS is set, e.g. KAFKA_TEST_BROKERS=localhost:9094 with the
// Compose stack running.
func TestFranzgoTransportPassesMessagingContract(t *testing.T) {
	brokers := os.Getenv("KAFKA_TEST_BROKERS")
	if brokers == "" {
		t.Skip("KAFKA_TEST_BROKERS not set")
	}
	seeds := strings.Split(brokers, ",")
	messagingtest.RunContract(t, func(t *testing.T) messagingtest.Transport {
		pub, err := franzgo.NewPublisher(seeds, kgo.AllowAutoTopicCreation())
		if err != nil {
			t.Fatal(err)
		}
		sub := franzgo.NewSubscriber(seeds, "contract-"+t.Name(), kgo.AllowAutoTopicCreation())
		return messagingtest.Transport{Publisher: pub, Subscriber: sub}
	})
}
