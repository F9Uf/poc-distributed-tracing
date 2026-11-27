package order_test

import (
	"context"
	"testing"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
)

func TestPlaceOrderConfirmsOrder(t *testing.T) {
	svc := order.NewService()

	got, err := svc.PlaceOrder(context.Background(), order.PlaceOrderRequest{
		CustomerID: "cust-1", ItemSKU: "SKU-001", Quantity: 2, Amount: 99.5,
	})
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if got.ID == "" {
		t.Error("expected an order ID")
	}
	if got.Status != "CONFIRMED" {
		t.Errorf("status = %q, want CONFIRMED", got.Status)
	}
	if got.CustomerID != "cust-1" || got.ItemSKU != "SKU-001" || got.Quantity != 2 || got.Amount != 99.5 {
		t.Errorf("order does not carry request data: %+v", got)
	}
}

func TestPlaceOrderAssignsUniqueIDs(t *testing.T) {
	svc := order.NewService()
	req := order.PlaceOrderRequest{CustomerID: "cust-1", ItemSKU: "SKU-001", Quantity: 1, Amount: 1}

	a, _ := svc.PlaceOrder(context.Background(), req)
	b, _ := svc.PlaceOrder(context.Background(), req)

	if a.ID == b.ID {
		t.Errorf("two orders got the same ID %q", a.ID)
	}
}
