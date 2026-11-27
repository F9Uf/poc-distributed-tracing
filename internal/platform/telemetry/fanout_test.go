package telemetry

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
)

func TestFanoutSendsEachRecordToEveryHandler(t *testing.T) {
	var a, b bytes.Buffer
	logger := slog.New(fanout{
		slog.NewJSONHandler(&a, nil),
		slog.NewTextHandler(&b, nil),
	})

	logger.Info("order placed", "order_id", "o-1")

	if !strings.Contains(a.String(), `"order_id":"o-1"`) {
		t.Errorf("first handler missed the record: %q", a.String())
	}
	if !strings.Contains(b.String(), "order_id=o-1") {
		t.Errorf("second handler missed the record: %q", b.String())
	}
}

func TestFanoutRespectsLevelOfEachHandler(t *testing.T) {
	var debug, info bytes.Buffer
	logger := slog.New(fanout{
		slog.NewTextHandler(&debug, &slog.HandlerOptions{Level: slog.LevelDebug}),
		slog.NewTextHandler(&info, &slog.HandlerOptions{Level: slog.LevelInfo}),
	})

	logger.Debug("only the debug sink should see this")

	if debug.Len() == 0 {
		t.Error("debug handler should receive a debug record")
	}
	if info.Len() != 0 {
		t.Errorf("info handler should drop a debug record, got %q", info.String())
	}
}

func TestFanoutWithAttrsAndGroupReachEveryHandler(t *testing.T) {
	var a, b bytes.Buffer
	logger := slog.New(fanout{
		slog.NewJSONHandler(&a, nil),
		slog.NewJSONHandler(&b, nil),
	}).With("service", "order-service").WithGroup("req")

	logger.Info("hit", "path", "/orders")

	for name, out := range map[string]string{"a": a.String(), "b": b.String()} {
		if !strings.Contains(out, `"service":"order-service"`) || !strings.Contains(out, `"req":{"path":"/orders"}`) {
			t.Errorf("handler %s lost attrs or group: %q", name, out)
		}
	}
}

func TestFanoutHandleUsesContext(t *testing.T) {
	var got context.Context
	spy := &spyHandler{onHandle: func(ctx context.Context) { got = ctx }}
	ctx := context.WithValue(context.Background(), ctxKey{}, "marker")

	slog.New(fanout{spy}).InfoContext(ctx, "x")

	if got == nil || got.Value(ctxKey{}) != "marker" {
		t.Error("context was not passed through to the handler")
	}
}

type ctxKey struct{}

type spyHandler struct {
	onHandle func(context.Context)
}

func (h *spyHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *spyHandler) Handle(ctx context.Context, _ slog.Record) error {
	h.onHandle(ctx)
	return nil
}
func (h *spyHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *spyHandler) WithGroup(string) slog.Handler      { return h }
