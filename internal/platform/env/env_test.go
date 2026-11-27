package env_test

import (
	"testing"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/env"
)

func TestOr(t *testing.T) {
	t.Setenv("ENV_TEST_SET", "value")
	t.Setenv("ENV_TEST_EMPTY", "")
	if got := env.Or("ENV_TEST_SET", "def"); got != "value" {
		t.Errorf("set: got %q", got)
	}
	if got := env.Or("ENV_TEST_EMPTY", "def"); got != "def" {
		t.Errorf("empty: got %q, want default", got)
	}
	if got := env.Or("ENV_TEST_UNSET_XYZ", "def"); got != "def" {
		t.Errorf("unset: got %q, want default", got)
	}
}
