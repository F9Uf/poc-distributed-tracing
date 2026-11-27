package order_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/F9Uf/poc-distributed-tracing/internal/order"
	"go.opentelemetry.io/otel/trace/noop"
)

var testTracer = noop.NewTracerProvider().Tracer("test")

// fakeInventory is a fake InventoryPort recording calls.
type fakeInventory struct {
	reserveErr error
	reserved   []reservation
	released   []string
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

func (f *fakeInventory) Release(_ context.Context, orderID string) error {
	f.released = append(f.released, orderID)
	return nil
}

// fakePayment is a fake PaymentPort recording calls.
type fakePayment struct {
	chargeErr error
	charged   []charge
}

type charge struct {
	orderID    string
	customerID string
	amount     float64
}

func (f *fakePayment) Charge(_ context.Context, orderID, customerID string, amount float64) error {
	f.charged = append(f.charged, charge{orderID, customerID, amount})
	return f.chargeErr
}

var validRequest = order.PlaceOrderRequest{
	CustomerID: "cust-1", ItemSKU: "SKU-001", Quantity: 2, Amount: 99.5,
}

func TestPlaceOrderConfirmsOrderWhenStockReservedAndPaid(t *testing.T) {
	inv := &fakeInventory{}
	pay := &fakePayment{}
	svc := order.NewService(inv, pay, &fakeEvents{}, testTracer)

	got, err := svc.PlaceOrder(context.Background(), validRequest)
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
	// Stock is reserved under the same order ID before the charge.
	if len(inv.reserved) != 1 || inv.reserved[0] != (reservation{got.ID, "SKU-001", 2}) {
		t.Errorf("reserve calls = %+v, want one for %s", inv.reserved, got.ID)
	}
	if len(pay.charged) != 1 || pay.charged[0] != (charge{got.ID, "cust-1", 99.5}) {
		t.Errorf("charge calls = %+v, want one for %s", pay.charged, got.ID)
	}
	if len(inv.released) != 0 {
		t.Errorf("release calls = %v on success, want none", inv.released)
	}
}

func TestPlaceOrderFailsWhenOutOfStockAndDoesNotCharge(t *testing.T) {
	inv := &fakeInventory{reserveErr: order.ErrOutOfStock}
	pay := &fakePayment{}
	svc := order.NewService(inv, pay, &fakeEvents{}, testTracer)

	got, err := svc.PlaceOrder(context.Background(), validRequest)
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
	if len(pay.charged) != 0 {
		t.Errorf("charged %d times after out of stock, want 0", len(pay.charged))
	}
}

func TestPlaceOrderDeclinedPaymentCompensatesByReleasingStock(t *testing.T) {
	inv := &fakeInventory{}
	pay := &fakePayment{chargeErr: order.ErrPaymentDeclined}
	svc := order.NewService(inv, pay, &fakeEvents{}, testTracer)

	got, err := svc.PlaceOrder(context.Background(), validRequest)
	if !errors.Is(err, order.ErrPaymentDeclined) {
		t.Fatalf("err = %v, want ErrPaymentDeclined", err)
	}
	if got.ID == "" {
		t.Error("expected order ID on failure")
	}
	if got.Status == order.StatusConfirmed {
		t.Error("declined order must not be CONFIRMED")
	}
	if len(inv.released) != 1 || inv.released[0] != got.ID {
		t.Errorf("release calls = %v, want [%s]", inv.released, got.ID)
	}
}

func TestPlaceOrderPaymentTimeoutCompensatesByReleasingStock(t *testing.T) {
	inv := &fakeInventory{}
	pay := &fakePayment{chargeErr: order.ErrPaymentTimeout}
	svc := order.NewService(inv, pay, &fakeEvents{}, testTracer)

	got, err := svc.PlaceOrder(context.Background(), validRequest)
	if !errors.Is(err, order.ErrPaymentTimeout) {
		t.Fatalf("err = %v, want ErrPaymentTimeout", err)
	}
	if len(inv.released) != 1 || inv.released[0] != got.ID {
		t.Errorf("release calls = %v, want [%s]", inv.released, got.ID)
	}
}

func TestPlaceOrderAssignsUniqueIDs(t *testing.T) {
	svc := order.NewService(&fakeInventory{}, &fakePayment{}, &fakeEvents{}, testTracer)

	a, _ := svc.PlaceOrder(context.Background(), validRequest)
	b, _ := svc.PlaceOrder(context.Background(), validRequest)

	if a.ID == b.ID {
		t.Errorf("two orders got the same ID %q", a.ID)
	}
}

// fakeEvents is a fake EventPublisherPort recording published events.
type fakeEvents struct {
	err       error
	published []order.Event
}

func (f *fakeEvents) PublishOrderEvent(_ context.Context, e order.Event) error {
	f.published = append(f.published, e)
	return f.err
}

func TestPlaceOrderPublishesOneEventPerOutcome(t *testing.T) {
	cases := []struct {
		name       string
		reserveErr error
		chargeErr  error
		wantType   string
		wantReason string
	}{
		{name: "success", wantType: "order.created", wantReason: ""},
		{name: "out of stock", reserveErr: order.ErrOutOfStock, wantType: "order.failed", wantReason: "out_of_stock"},
		{name: "declined", chargeErr: order.ErrPaymentDeclined, wantType: "order.failed", wantReason: "payment_declined"},
		{name: "timeout", chargeErr: order.ErrPaymentTimeout, wantType: "order.failed", wantReason: "payment_timeout"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			events := &fakeEvents{}
			svc := order.NewService(&fakeInventory{reserveErr: tc.reserveErr}, &fakePayment{chargeErr: tc.chargeErr}, events, testTracer)

			got, _ := svc.PlaceOrder(context.Background(), validRequest)

			if len(events.published) != 1 {
				t.Fatalf("published %d events, want 1", len(events.published))
			}
			e := events.published[0]
			if e.Type != tc.wantType || e.Reason != tc.wantReason {
				t.Errorf("event type/reason = %q/%q, want %q/%q", e.Type, e.Reason, tc.wantType, tc.wantReason)
			}
			if e.OrderID != got.ID || e.CustomerID != "cust-1" || e.ItemSKU != "SKU-001" || e.Quantity != 2 || e.Amount != 99.5 {
				t.Errorf("event does not describe the order: %+v", e)
			}
			if e.EventID == "" || e.EventID == got.ID {
				t.Errorf("event ID = %q, want a distinct non-empty ID", e.EventID)
			}
			if e.OccurredAt.IsZero() {
				t.Error("event has no occurred_at")
			}
		})
	}
}

func TestPlaceOrderStillConfirmsWhenEventPublishFails(t *testing.T) {
	svc := order.NewService(&fakeInventory{}, &fakePayment{}, &fakeEvents{err: errors.New("broker down")}, testTracer)

	got, err := svc.PlaceOrder(context.Background(), validRequest)
	if err != nil || got.Status != order.StatusConfirmed {
		t.Errorf("PlaceOrder = %+v, %v; want CONFIRMED, nil", got, err)
	}
}

func TestPlaceOrderKeepsDomainErrorWhenFailureEventPublishFails(t *testing.T) {
	svc := order.NewService(&fakeInventory{reserveErr: order.ErrOutOfStock}, &fakePayment{}, &fakeEvents{err: errors.New("broker down")}, testTracer)

	_, err := svc.PlaceOrder(context.Background(), validRequest)
	if !errors.Is(err, order.ErrOutOfStock) {
		t.Errorf("err = %v, want ErrOutOfStock", err)
	}
}

type failingRelease struct{ fakeInventory }

func (failingRelease) Release(context.Context, string) error { return errors.New("release boom") }

type failingEvents struct{}

func (failingEvents) PublishOrderEvent(context.Context, order.Event) error {
	return errors.New("publish boom")
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

func TestPlaceOrderLogsFailedReleaseAndFailedPublishWithoutChangingResult(t *testing.T) {
	buf := captureLogs(t)
	svc := order.NewService(&failingRelease{}, &fakePayment{chargeErr: order.ErrPaymentDeclined}, failingEvents{}, testTracer)

	_, err := svc.PlaceOrder(context.Background(), validRequest)
	if !errors.Is(err, order.ErrPaymentDeclined) {
		t.Fatalf("err = %v, want ErrPaymentDeclined", err)
	}
	logs := buf.String()
	for _, want := range []string{"release boom", "publish boom"} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs lack %q:\n%s", want, logs)
		}
	}
}
