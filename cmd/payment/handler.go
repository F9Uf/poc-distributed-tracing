package main

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/labstack/echo/v5"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/payment"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpserver"
)

type chargeRequest struct {
	OrderID    string  `json:"order_id"`
	CustomerID string  `json:"customer_id"`
	Amount     float64 `json:"amount"`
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
		return c.JSON(http.StatusBadRequest, httpserver.ErrorResponse{Error: "invalid request body"})
	}

	customerID := httpserver.AnnotateCustomer(ctx)
	slog.InfoContext(ctx, "charge payment", "order_id", req.OrderID, "customer.id", customerID)

	err := h.svc.Charge(ctx, req.OrderID, req.CustomerID, req.Amount)
	switch {
	case err == nil:
		return c.JSON(http.StatusOK, map[string]string{"status": "APPROVED"})
	case errors.Is(err, payment.ErrDeclined):
		httpserver.MarkSpanError(ctx, err)
		return c.JSON(http.StatusPaymentRequired, httpserver.ErrorResponse{Error: "payment declined"})
	default:
		httpserver.MarkSpanError(ctx, err)
		slog.ErrorContext(ctx, "charge failed", "order_id", req.OrderID, "error", err)
		return c.JSON(http.StatusInternalServerError, httpserver.ErrorResponse{Error: httpserver.InternalErrorMessage})
	}
}
