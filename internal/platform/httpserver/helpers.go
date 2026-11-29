package httpserver

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// InternalErrorMessage is the client-facing message for unexpected failures;
// the real error is logged server-side, never returned.
const InternalErrorMessage = "internal error"

// CustomerBaggageKey is the W3C baggage member that carries the customer id.
const CustomerBaggageKey = "customer.id"

// ErrorResponse is the JSON error body shared by the HTTP services.
// order_id and trace_id are omitted when empty.
type ErrorResponse struct {
	Error   string `json:"error"`
	OrderID string `json:"order_id,omitempty"`
	TraceID string `json:"trace_id,omitempty"`
}

// MarkSpanError records a failure on the server span. The echo middleware only
// flags 5xx responses by itself, so business errors such as 402 and 409 are
// marked here.
func MarkSpanError(ctx context.Context, err error) {
	trace.SpanFromContext(ctx).SetStatus(codes.Error, err.Error())
}

// CustomerID returns the customer.id carried in the incoming W3C baggage, or
// "" when absent.
func CustomerID(ctx context.Context) string {
	return baggage.FromContext(ctx).Member(CustomerBaggageKey).Value()
}

// AnnotateCustomer reads customer.id from baggage, records it as a
// customer.id attribute on the server span and returns it ("" when absent).
func AnnotateCustomer(ctx context.Context) string {
	id := CustomerID(ctx)
	if id != "" {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String(CustomerBaggageKey, id))
	}
	return id
}
