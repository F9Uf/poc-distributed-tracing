package order_test

import (
	"context"
	"errors"
	"testing"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
)

// fakeInventory is a fake InventoryPort recording calls.
type fakeInventory struct {
	reserveErr error
	reserved   []reservation
}

type reservation struct {
	orderID  string
	sku      string
	quantity int
}

func (f *fakeInventory) Reserve(_ context.Context, orderID, sku string, quantity int) error {
	f.reserved = append(f.reserved, reservation{orderID, sku, quantity})
	return f.reserveErr
}

func (f *fakeInventory) Release(context.Context, string) error { return nil }

func TestPlaceOrderConfirmsOrderWhenStockReserved(t *testing.T) {
	inv := &fakeInventory{}
	svc := order.NewService(inv)

	got, err := svc.PlaceOrder(context.Background(), order.PlaceOrderRequest{
		CustomerID: "cust-1", ItemSKU: "SKU-001", Quantity: 2, Amount: 99.5,
	})
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if got.ID == "" {
		t.Error("expected an order ID")
	}
	if got.Status != order.StatusConfirmed {
		t.Errorf("status = %q, want CONFIRMED", got.Status)
	}
	if got.CustomerID != "cust-1" || got.ItemSKU != "SKU-001" || got.Quantity != 2 || got.Amount != 99.5 {
		t.Errorf("order does not carry request data: %+v", got)
	}
	// Stock is reserved under the same order ID before confirmation.
	if len(inv.reserved) != 1 {
		t.Fatalf("reserve calls = %d, want 1", len(inv.reserved))
	}
	want := reservation{got.ID, "SKU-001", 2}
	if inv.reserved[0] != want {
		t.Errorf("reserve = %+v, want %+v", inv.reserved[0], want)
	}
}

func TestPlaceOrderFailsWhenOutOfStock(t *testing.T) {
	inv := &fakeInventory{reserveErr: order.ErrOutOfStock}
	svc := order.NewService(inv)

	got, err := svc.PlaceOrder(context.Background(), order.PlaceOrderRequest{
		CustomerID: "cust-1", ItemSKU: "SKU-RARE", Quantity: 2, Amount: 10,
	})
	if !errors.Is(err, order.ErrOutOfStock) {
		t.Fatalf("err = %v, want ErrOutOfStock", err)
	}
	// The order ID is still returned so the caller can report it.
	if got.ID == "" {
		t.Error("expected order ID on failure")
	}
	if got.Status == order.StatusConfirmed {
		t.Error("out-of-stock order must not be CONFIRMED")
	}
}

func TestPlaceOrderAssignsUniqueIDs(t *testing.T) {
	svc := order.NewService(&fakeInventory{})
	req := order.PlaceOrderRequest{CustomerID: "cust-1", ItemSKU: "SKU-001", Quantity: 1, Amount: 1}

	a, _ := svc.PlaceOrder(context.Background(), req)
	b, _ := svc.PlaceOrder(context.Background(), req)

	if a.ID == b.ID {
		t.Errorf("two orders got the same ID %q", a.ID)
	}
}
