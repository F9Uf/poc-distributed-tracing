package main

import (
	"log/slog"
	"net/http"

	"github.com/labstack/echo/v5"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpserver"
)

type placeOrderRequest struct {
	CustomerID string  `json:"customer_id"`
	ItemSKU    string  `json:"item_sku"`
	Quantity   int     `json:"quantity"`
	Amount     float64 `json:"amount"`
}

type placeOrderResponse struct {
	OrderID string `json:"order_id"`
	Status  string `json:"status"`
	TraceID string `json:"trace_id"`
}

type errorResponse struct {
	Error   string `json:"error"`
	OrderID string `json:"order_id,omitempty"`
	TraceID string `json:"trace_id"`
}

type handler struct{ svc *order.Service }

// newRouter wires the order-service HTTP API. tp may be nil (global provider).
func newRouter(svc *order.Service, tp trace.TracerProvider) *echo.Echo {
	e := httpserver.New(tp)
	h := handler{svc: svc}
	e.POST("/orders", h.placeOrder)
	return e
}

func (h handler) placeOrder(c *echo.Context) error {
	ctx := c.Request().Context()
	traceID := trace.SpanContextFromContext(ctx).TraceID().String()
	// Expose the trace context to the client (spec: traceparent response header).
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(c.Response().Header()))

	var req placeOrderRequest
	if err := c.Bind(&req); err != nil {
		return c.JSON(http.StatusBadRequest, errorResponse{Error: "invalid request body", TraceID: traceID})
	}

	o, err := h.svc.PlaceOrder(ctx, order.PlaceOrderRequest{
		CustomerID: req.CustomerID, ItemSKU: req.ItemSKU, Quantity: req.Quantity, Amount: req.Amount,
	})
	if err != nil {
		slog.ErrorContext(ctx, "place order failed", "error", err)
		return c.JSON(http.StatusInternalServerError, errorResponse{Error: err.Error(), OrderID: o.ID, TraceID: traceID})
	}

	slog.InfoContext(ctx, "order placed", "order_id", o.ID, "status", string(o.Status), "customer_id", o.CustomerID)
	return c.JSON(http.StatusCreated, placeOrderResponse{OrderID: o.ID, Status: string(o.Status), TraceID: traceID})
}
