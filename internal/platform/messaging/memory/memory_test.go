package memory_test

import (
	"testing"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging/memory"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/messaging/messagingtest"
)

func TestMemoryTransportPassesMessagingContract(t *testing.T) {
	messagingtest.RunContract(t, func(t *testing.T) messagingtest.Transport {
		b := memory.NewBroker()
		return messagingtest.Transport{Publisher: b, Subscriber: b}
	})
}
