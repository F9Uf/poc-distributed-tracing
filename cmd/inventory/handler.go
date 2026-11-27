package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/labstack/echo/v5"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/inventory"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpserver"
)

type reserveRequest struct {
	OrderID  string `json:"order_id"`
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

type releaseRequest struct {
	OrderID string `json:"order_id"`
}

type errorResponse struct {
	Error string `json:"error"`
}

type handler struct{ svc *inventory.Service }

// newRouter wires the inventory-service HTTP API. tp may be nil (global provider).
func newRouter(svc *inventory.Service, tp trace.TracerProvider) *echo.Echo {
	e := httpserver.New(tp)
	h := handler{svc: svc}
	e.POST("/inventory/reserve", h.reserve)
	e.POST("/inventory/release", h.release)
	return e
}

func (h handler) reserve(c *echo.Context) error {
	ctx := c.Request().Context()
	var req reserveRequest
	if err := c.Bind(&req); err != nil {
		return c.JSON(http.StatusBadRequest, errorResponse{Error: "invalid request body"})
	}
	customerID := baggage.FromContext(ctx).Member("customer.id").Value()
	slog.InfoContext(ctx, "reserve stock", "order_id", req.OrderID, "sku", req.SKU,
		"quantity", req.Quantity, "customer_id", customerID)

	err := h.svc.Reserve(ctx, req.OrderID, req.SKU, req.Quantity)
	switch {
	case err == nil:
		return c.JSON(http.StatusOK, map[string]string{"status": "RESERVED"})
	case errors.Is(err, inventory.ErrOutOfStock):
		markSpanError(ctx, err)
		return c.JSON(http.StatusConflict, errorResponse{Error: "out of stock"})
	case errors.Is(err, inventory.ErrUnknownSKU), errors.Is(err, inventory.ErrInvalidQuantity):
		return c.JSON(http.StatusBadRequest, errorResponse{Error: err.Error()})
	default:
		markSpanError(ctx, err)
		return c.JSON(http.StatusInternalServerError, errorResponse{Error: err.Error()})
	}
}

func (h handler) release(c *echo.Context) error {
	ctx := c.Request().Context()
	var req releaseRequest
	if err := c.Bind(&req); err != nil {
		return c.JSON(http.StatusBadRequest, errorResponse{Error: "invalid request body"})
	}
	if err := h.svc.Release(ctx, req.OrderID); err != nil {
		markSpanError(ctx, err)
		return c.JSON(http.StatusInternalServerError, errorResponse{Error: err.Error()})
	}
	return c.JSON(http.StatusOK, map[string]string{"status": "RELEASED"})
}

// markSpanError records a failure on the server span. The echo middleware only
// flags 5xx responses by itself, so business errors such as 409 are marked here.
func markSpanError(ctx context.Context, err error) {
	trace.SpanFromContext(ctx).SetStatus(codes.Error, err.Error())
}
