package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/labstack/echo/v5"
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
		return c.JSON(http.StatusBadRequest, httpserver.ErrorResponse{Error: "invalid request body"})
	}
	customerID := httpserver.AnnotateCustomer(ctx)
	slog.InfoContext(ctx, "reserve stock", "order_id", req.OrderID, "sku", req.SKU,
		"quantity", req.Quantity, "customer.id", customerID)

	err := h.svc.Reserve(ctx, req.OrderID, req.SKU, req.Quantity)
	switch {
	case err == nil:
		return c.JSON(http.StatusOK, map[string]string{"status": "RESERVED"})
	case errors.Is(err, inventory.ErrOutOfStock):
		httpserver.MarkSpanError(ctx, err)
		return c.JSON(http.StatusConflict, httpserver.ErrorResponse{Error: "out of stock"})
	case errors.Is(err, inventory.ErrUnknownSKU), errors.Is(err, inventory.ErrInvalidQuantity):
		return c.JSON(http.StatusBadRequest, httpserver.ErrorResponse{Error: err.Error()})
	default:
		return internalError(c, ctx, err)
	}
}

func (h handler) release(c *echo.Context) error {
	ctx := c.Request().Context()
	var req releaseRequest
	if err := c.Bind(&req); err != nil {
		return c.JSON(http.StatusBadRequest, httpserver.ErrorResponse{Error: "invalid request body"})
	}
	httpserver.AnnotateCustomer(ctx)
	if err := h.svc.Release(ctx, req.OrderID); err != nil {
		return internalError(c, ctx, err)
	}
	return c.JSON(http.StatusOK, map[string]string{"status": "RELEASED"})
}

// internalError logs err and answers 500 without leaking its text to the client.
func internalError(c *echo.Context, ctx context.Context, err error) error {
	httpserver.MarkSpanError(ctx, err)
	slog.ErrorContext(ctx, "request failed", "error", err)
	return c.JSON(http.StatusInternalServerError, httpserver.ErrorResponse{Error: httpserver.InternalErrorMessage})
}
