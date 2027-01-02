package booking

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"ticketing/internal/events"
)

func overdue(t *testing.T, s *Store, seat string) Order {
	t.Helper()
	o, err := s.Reserve(t.Context(), owner(t, s), seat, rand.Text())
	must(t, err)
	_, err = s.DB.Exec("UPDATE orders SET expires_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?", o.ID)
	must(t, err)
	return o
}

func TestExpirationSkipsLockedOrder(t *testing.T) {
	s := testStore(t)
	locked := overdue(t, s, "A1")
	other := overdue(t, s, "A2")
	active, err := s.Reserve(t.Context(), owner(t, s), "A3", "active")
	must(t, err)

	// Simulate another replica finishing checkout while the sweep starts.
	tx, err := s.DB.Begin()
	must(t, err)
	defer tx.Rollback()
	var id string
	must(t, tx.QueryRow("SELECT id FROM orders WHERE id=? FOR UPDATE", locked.ID).Scan(&id))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	n, err := s.ExpireBatch(ctx)
	must(t, err)
	if n != 1 || count(t, s, "orders WHERE id=? AND status='expired'", other.ID) != 1 {
		t.Fatal("the unlocked hold should expire without waiting for the locked one")
	}
	must(t, tx.Rollback())
	n, err = s.ExpireBatch(ctx)
	must(t, err)
	if n != 1 || count(t, s, "orders WHERE id=? AND status='expired'", locked.ID) != 1 ||
		count(t, s, "seats WHERE order_id=?", active.ID) != 1 {
		t.Fatal("the next sweep should release only the previously locked hold")
	}
}

func TestConcurrentExpiryAndLatePayment(t *testing.T) {
	s := testStore(t)
	o := overdue(t, s, "A4")
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			<-start
			if _, err := s.Expire(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	for _, action := range []string{"paid", "cancelled"} {
		wg.Go(func() {
			<-start
			if _, err := s.Finish(t.Context(), o.owner, o.ID, action); !errors.Is(err, ErrState) {
				t.Errorf("late %s returned %v", action, err)
			}
		})
	}
	close(start)
	wg.Wait()

	orders, err := s.List(t.Context(), o.owner)
	must(t, err)
	if len(orders) != 1 || orders[0].Status != "expired" || orders[0].version != 2 ||
		count(t, s, "seats WHERE id=? AND order_id IS NULL", o.SeatID) != 1 ||
		count(t, s, "outbox WHERE order_id=?", o.ID) != 2 {
		t.Fatal("expected one expiration, a released seat and two outbox entries")
	}
	var payload []byte
	must(t, s.DB.QueryRow("SELECT payload FROM outbox WHERE order_id=? AND version=2", o.ID).Scan(&payload))
	var snapshot events.Event
	must(t, json.Unmarshal(payload, &snapshot))
	if snapshot != orders[0].event() {
		t.Errorf("expired event %+v differs from order %+v", snapshot, orders[0])
	}
}

func TestExpiryBatchRollback(t *testing.T) {
	s := testStore(t)
	a, b := overdue(t, s, "A5"), overdue(t, s, "A6")
	assertRollback := func() {
		t.Helper()
		if n, err := s.ExpireBatch(t.Context()); err == nil || n != 0 {
			t.Fatalf("unexpected committed expirations: %d, error %v", n, err)
		}
		if count(t, s, "orders WHERE id IN (?,?) AND status='held' AND version=1", a.ID, b.ID) != 2 ||
			count(t, s, "seats WHERE order_id=?", a.ID) != 1 ||
			count(t, s, "outbox WHERE order_id=? AND version=2", a.ID) != 0 {
			t.Fatal("failed batch leaked a partial expiration")
		}
	}
	// A collision on one event must also roll back its sibling's seat release.
	_, err := s.DB.Exec("INSERT INTO outbox(order_id,version,payload) VALUES (?,2,'fixture')", b.ID)
	must(t, err)
	assertRollback()
	_, err = s.DB.Exec("DELETE FROM outbox WHERE order_id=? AND version=2", b.ID)
	must(t, err)

	// Simulate stale ownership. The old hold must never release the new seat.
	_, err = s.DB.Exec("UPDATE seats SET order_id=NULL WHERE order_id=?", b.ID)
	must(t, err)
	replacement, err := s.Reserve(t.Context(), owner(t, s), b.SeatID, "new")
	must(t, err)
	assertRollback()
	if count(t, s, "seats WHERE id=? AND order_id=?", b.SeatID, replacement.ID) != 1 {
		t.Fatal("expiry removed a different order's seat")
	}
}

func TestExpiryDrainsFullBatches(t *testing.T) {
	s := testStore(t)
	s.HoldTTL = time.Microsecond
	ctx := t.Context()
	prefix := rand.Text()
	pattern := prefix + "%"
	t.Cleanup(func() {
		for _, query := range []string{
			"DELETE FROM outbox WHERE order_id IN (SELECT id FROM orders WHERE owner LIKE ?)",
			"DELETE FROM orders WHERE owner LIKE ?",
		} {
			if _, err := s.DB.Exec(query, pattern); err != nil {
				t.Error(err)
			}
		}
	})
	const total = 2*expiryBatchSize + 1
	for i := range total {
		seat := fmt.Sprintf("Z%03d", i)
		_, err := s.DB.Exec("INSERT INTO seats(id) VALUES (?)", seat)
		must(t, err)
		t.Cleanup(func() {
			if _, err := s.DB.Exec("DELETE FROM seats WHERE id=?", seat); err != nil {
				t.Error(err)
			}
		})
		_, err = s.claim(ctx, rand.Text(), prefix+seat, seat, "first")
		must(t, err)
	}
	n, err := s.ExpireBatch(ctx)
	must(t, err)
	if n != expiryBatchSize {
		t.Fatalf("expired %d holds in one batch, want %d", n, expiryBatchSize)
	}
	n, err = s.Expire(ctx)
	must(t, err)
	if n != total-expiryBatchSize {
		t.Fatalf("drained %d holds, want %d", n, total-expiryBatchSize)
	}
	n, err = s.Expire(ctx)
	must(t, err)
	if n != 0 {
		t.Fatalf("idle sweep returned %d holds", n)
	}
	if count(t, s, "orders WHERE owner LIKE ? AND status='expired' AND version=2", pattern) != total ||
		count(t, s, "outbox WHERE order_id IN (SELECT id FROM orders WHERE owner LIKE ?)", pattern) != 2*total ||
		count(t, s, "seats WHERE order_id IN (SELECT id FROM orders WHERE owner LIKE ?)", pattern) != 0 {
		t.Fatal("expiry did not drain all batches")
	}
}
