package main

import (
	"testing"
	"time"
)

func TestExpiryObservationWindow(t *testing.T) {
	first := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	r := result{Orders: 15600, FirstDueUTC: first, LastDueUTC: first.Add(3 * time.Second)}
	r.releaseObserved(first.Add(3120 * time.Millisecond))
	if r.FirstDeadlineToReleaseSeconds != 3.12 || r.LastDeadlineToReleaseMS != 120 || r.ObservedReleasesPerSecond != 5000 {
		t.Fatalf("inconsistent observation window: %+v", r)
	}
}

func TestExpiryReconciliation(t *testing.T) {
	r := result{Orders: 2, Expired: 2, Seats: 98, Events: 4, Receipts: 4, Projections: 2}
	if !r.reconciled(2) {
		t.Fatal("complete inventory failed audit")
	}
	for _, field := range []*int{&r.Orders, &r.Expired, &r.Seats, &r.SeatsClaimed, &r.Events,
		&r.Receipts, &r.Projections, &r.PendingAfterDrain, &r.WrongOrders, &r.MissingEvents,
		&r.WrongReceipts, &r.WrongProjections} {
		*field++
		if r.reconciled(2) {
			t.Fatalf("audit accepted a mismatch: %+v", r)
		}
		*field--
	}
}
