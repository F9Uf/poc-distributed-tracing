// Package payment is the payment domain: deciding whether a charge is approved.
// It knows nothing about HTTP or OpenTelemetry.
package payment

import (
	"context"
	"errors"
	"time"
)

// ErrDeclined is returned when a charge is refused.
var ErrDeclined = errors.New("payment declined")

// SlowCustomerID is the deterministic customer whose charges are slow.
const SlowCustomerID = "cust-slow"

// declineAbove is the largest amount that is approved.
const declineAbove = 10000

// Service decides charges.
type Service struct {
	slowDelay time.Duration
}

// NewService returns a Service that waits slowDelay before approving charges
// for SlowCustomerID.
func NewService(slowDelay time.Duration) *Service {
	return &Service{slowDelay: slowDelay}
}

// Charge approves or declines a charge for orderID. Amounts above the limit are
// declined. Charges for SlowCustomerID wait before deciding, and stop early
// with the context's error if the caller gives up.
func (s *Service) Charge(ctx context.Context, orderID, customerID string, amount float64) error {
	if customerID == SlowCustomerID {
		timer := time.NewTimer(s.slowDelay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if amount > declineAbove {
		return ErrDeclined
	}
	return nil
}
