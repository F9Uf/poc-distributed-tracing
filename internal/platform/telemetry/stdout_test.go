package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

// Fixed IDs (W3C trace-context example values) so expectations are literals,
// not recomputed from the code under test.
const (
	wantTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	wantSpanID  = "00f067aa0ba902b7"
)

func contextWithSpan(t *testing.T) context.Context {
	t.Helper()
	tid, err := trace.TraceIDFromHex(wantTraceID)
	if err != nil {
		t.Fatal(err)
	}
	sid, err := trace.SpanIDFromHex(wantSpanID)
	if err != nil {
		t.Fatal(err)
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: tid, SpanID: sid, TraceFlags: trace.FlagsSampled})
	return trace.ContextWithSpanContext(context.Background(), sc)
}

// decodeOneLine parses the single JSON record written to buf.
func decodeOneLine(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("stdout line is not JSON: %v; line=%q", err, buf.String())
	}
	return rec
}

func TestStdoutHandlerAddsTraceAndSpanIDsFromContext(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(newStdoutHandler(&buf, slog.LevelInfo))

	logger.InfoContext(contextWithSpan(t), "order placed", "order_id", "o-1")

	rec := decodeOneLine(t, &buf)
	if rec["trace_id"] != wantTraceID {
		t.Errorf("trace_id = %v, want %s", rec["trace_id"], wantTraceID)
	}
	if rec["span_id"] != wantSpanID {
		t.Errorf("span_id = %v, want %s", rec["span_id"], wantSpanID)
	}
	if rec["order_id"] != "o-1" || rec["msg"] != "order placed" {
		t.Errorf("record lost its own attrs or message: %v", rec)
	}
}

func TestStdoutHandlerOmitsIDsWithoutActiveSpan(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(newStdoutHandler(&buf, slog.LevelInfo))

	logger.InfoContext(context.Background(), "startup")

	rec := decodeOneLine(t, &buf)
	for _, key := range []string{"trace_id", "span_id"} {
		if _, ok := rec[key]; ok {
			t.Errorf("%s should be absent without a span, got %v", key, rec[key])
		}
	}
}

func TestStdoutHandlerKeepsEnrichmentAfterWithAttrs(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(newStdoutHandler(&buf, slog.LevelInfo)).With("service", "order-service")

	logger.InfoContext(contextWithSpan(t), "hit")

	rec := decodeOneLine(t, &buf)
	if rec["service"] != "order-service" {
		t.Errorf("service = %v, want order-service", rec["service"])
	}
	if rec["trace_id"] != wantTraceID || rec["span_id"] != wantSpanID {
		t.Errorf("enrichment lost after With: trace_id=%v span_id=%v", rec["trace_id"], rec["span_id"])
	}
}

func TestStdoutHandlerRespectsLevel(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(newStdoutHandler(&buf, slog.LevelInfo))

	logger.DebugContext(contextWithSpan(t), "too chatty")

	if buf.Len() != 0 {
		t.Errorf("debug record should be dropped at info level, got %q", buf.String())
	}
}
