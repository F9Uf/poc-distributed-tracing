package main

import (
	"context"
	"errors"
	"net/http"

	"github.com/labstack/echo/v5"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/payment"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpserver"
)

type chargeRequest struct {
	OrderID    string  `json:"order_id"`
	CustomerID string  `json:"customer_id"`
	Amount     float64 `json:"amount"`
}

type errorResponse struct {
	Error string `json:"error"`
}

type handler struct{ svc *payment.Service }

// newRouter wires the payment-service HTTP API. tp may be nil (global provider).
func newRouter(svc *payment.Service, tp trace.TracerProvider) *echo.Echo {
	e := httpserver.New(tp)
	h := handler{svc: svc}
	e.POST("/payments/charge", h.charge)
	return e
}

func (h handler) charge(c *echo.Context) error {
	ctx := c.Request().Context()
	var req chargeRequest
	if err := c.Bind(&req); err != nil {
		return c.JSON(http.StatusBadRequest, errorResponse{Error: "invalid request body"})
	}

	err := h.svc.Charge(ctx, req.OrderID, req.CustomerID, req.Amount)
	switch {
	case err == nil:
		return c.JSON(http.StatusOK, map[string]string{"status": "APPROVED"})
	case errors.Is(err, payment.ErrDeclined):
		markSpanError(ctx, err)
		return c.JSON(http.StatusPaymentRequired, errorResponse{Error: "payment declined"})
	default:
		markSpanError(ctx, err)
		return c.JSON(http.StatusInternalServerError, errorResponse{Error: err.Error()})
	}
}

// markSpanError records a business failure on the server span. The echo
// middleware only flags 5xx responses by itself, so 402 is marked here.
func markSpanError(ctx context.Context, err error) {
	trace.SpanFromContext(ctx).SetStatus(codes.Error, err.Error())
}
