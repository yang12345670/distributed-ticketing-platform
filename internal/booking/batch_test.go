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

	"github.com/go-sql-driver/mysql"
	"ticketing/internal/events"
)

// With every caller already gone the timer must complete all waiters without
// touching MySQL. No services are needed for this case.
func TestCanceledClaimBatch(t *testing.T) {
	s := &Store{BatchWindow: time.Millisecond}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := s.reserveClaim(ctx, "id", "buyer", "A1", "key"); got.ID != "" || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled reservation: %+v, %v", got, err)
	}
}

func TestClaimManyRollsBackAllHolds(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	a := claimRequest{rand.Text(), owner(t, s), "C1", "first", ctx}
	b := claimRequest{rand.Text(), owner(t, s), "C1", "second", ctx}
	checkRollback := func() {
		t.Helper()
		if count(t, s, "orders WHERE id IN (?,?)", a.id, b.id) != 0 ||
			count(t, s, "seats WHERE order_id IN (?,?)", a.id, b.id) != 0 ||
			count(t, s, "outbox WHERE order_id=?", a.id) != 0 {
			t.Fatal("a failed batch leaked an order, seat claim or event")
		}
	}

	// Two buyers reach MySQL for one seat, as can happen after guard expiry.
	if _, err := s.claimMany(ctx, []claimRequest{a, b}); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate seat returned %v", err)
	}
	checkRollback()

	// Fail the very last write after two different seats were both claimed.
	b.seat = "C2"
	_, err := s.DB.Exec("INSERT INTO outbox (order_id,version,payload) VALUES (?,1,'fixture')", b.id)
	must(t, err)
	defer s.DB.Exec("DELETE FROM outbox WHERE order_id=?", b.id)
	_, err = s.claimMany(ctx, []claimRequest{a, b})
	var duplicate *mysql.MySQLError
	if !errors.As(err, &duplicate) || duplicate.Number != 1062 {
		t.Fatalf("expected duplicate outbox key, got %v", err)
	}
	checkRollback()
}

type buyer struct {
	owner, seat, key string
	order            Order
	err              error
}

// Exercise the real guard and batch queue. Observe the queue under its mutex so
// the test cannot pass by accidentally sending two separate transactions.
func submitTogether(t *testing.T, s *Store, a, b *buyer, cancelFirst bool) *claimGroup {
	t.Helper()
	s.BatchWindow = 500 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var wg sync.WaitGroup
	wg.Go(func() { a.order, a.err = s.Reserve(ctx, a.owner, a.seat, a.key) })
	wg.Go(func() { b.order, b.err = s.Reserve(t.Context(), b.owner, b.seat, b.key) })
	var group *claimGroup
	stop := time.Now().Add(s.BatchWindow)
	for time.Now().Before(stop) {
		s.batches.Lock()
		if g := s.batches.group; g != nil && len(g.items) == 2 {
			group = g
			if cancelFirst {
				cancel()
			}
		}
		s.batches.Unlock()
		if group != nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	wg.Wait()
	if group == nil {
		t.Fatalf("buyers missed the shared window: %v, %v", a.err, b.err)
	}
	if n, err := s.Redis.Exists(t.Context(), "ticket:seat:"+a.seat, "ticket:seat:"+b.seat).Result(); err != nil || n != 0 {
		t.Fatalf("remaining Redis guards: %d, error %v", n, err)
	}
	must(t, b.err)
	assertBatchedHold(t, s, b)
	return group
}

func assertBatchedHold(t *testing.T, s *Store, b *buyer) {
	t.Helper()
	o := b.order
	if o.ID == "" || o.owner != b.owner || o.SeatID != b.seat || o.Status != "held" || o.version != 1 ||
		o.Price != Price || o.ExpiresAt.Sub(o.CreatedAt) != s.HoldTTL ||
		count(t, s, "seats WHERE id=? AND order_id=?", b.seat, o.ID) != 1 {
		t.Fatalf("wrong confirmation for seat %s: %+v", b.seat, o)
	}
	var raw []byte
	must(t, s.DB.QueryRow("SELECT payload FROM outbox WHERE order_id=? AND version=1", o.ID).Scan(&raw))
	var snapshot events.Event
	must(t, json.Unmarshal(raw, &snapshot))
	if snapshot != o.event() {
		t.Fatalf("outbox snapshot %+v differs from confirmation %+v", snapshot, o)
	}
}

func TestBatchedSeatConflictFallsBack(t *testing.T) {
	s := testStore(t)
	winner, err := s.Reserve(t.Context(), owner(t, s), "C3", "winner")
	must(t, err)
	a := &buyer{owner: owner(t, s), seat: "C3", key: "taken"}
	b := &buyer{owner: owner(t, s), seat: "C4", key: "available"}
	g := submitTogether(t, s, a, b, false)
	if !errors.Is(g.err, ErrConflict) || !errors.Is(a.err, ErrConflict) || a.order.ID != "" ||
		count(t, s, "seats WHERE id='C3' AND order_id=?", winner.ID) != 1 ||
		count(t, s, "orders WHERE owner=?", a.owner) != 0 {
		t.Fatalf("expected isolated seat conflict: group=%v buyer=%v", g.err, a.err)
	}
}

func TestBatchedReplayAfterCancellation(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	a := &buyer{owner: owner(t, s), seat: "C5", key: "retry"}
	b := &buyer{owner: owner(t, s), seat: "C6", key: "new"}
	first, err := s.Reserve(ctx, a.owner, a.seat, a.key)
	must(t, err)
	cancelled, err := s.Finish(ctx, a.owner, first.ID, "cancelled")
	must(t, err)
	g := submitTogether(t, s, a, b, false)
	must(t, a.err)
	var duplicate *mysql.MySQLError
	if !errors.As(g.err, &duplicate) || duplicate.Number != 1062 || a.order != cancelled ||
		count(t, s, "orders WHERE owner=?", a.owner) != 1 ||
		count(t, s, "outbox WHERE order_id=?", first.ID) != 2 ||
		count(t, s, "seats WHERE id='C5' AND order_id IS NULL") != 1 {
		t.Fatalf("replay did not return the cancelled order: %+v, group=%v", a.order, g.err)
	}
}

func TestBatchedRequestCancellation(t *testing.T) {
	s := testStore(t)
	a := &buyer{owner: owner(t, s), seat: "C7", key: "withdrawn"}
	b := &buyer{owner: owner(t, s), seat: "C8", key: "live"}
	g := submitTogether(t, s, a, b, true)
	must(t, g.err)
	if len(g.orders) != 1 || !errors.Is(a.err, context.Canceled) || a.order.ID != "" ||
		count(t, s, "orders WHERE owner=?", a.owner) != 0 ||
		count(t, s, "seats WHERE id='C7' AND order_id IS NULL") != 1 {
		t.Fatalf("cancelled buyer affected the batch: %+v, %v", g.orders, a.err)
	}
}

func TestConcurrentBatchedReservations(t *testing.T) {
	s := testStore(t)
	s.BatchWindow = 20 * time.Millisecond
	buyers := make([]buyer, 2*maxClaims+1)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range buyers {
		b := &buyers[i]
		b.seat = fmt.Sprintf("T%03d", i)
		_, err := s.DB.Exec("INSERT INTO seats(id) VALUES (?)", b.seat)
		must(t, err)
		t.Cleanup(func() {
			_, err := s.DB.Exec("DELETE FROM seats WHERE id=?", b.seat)
			if err != nil {
				t.Error(err)
			}
		})
		b.owner, b.key = owner(t, s), "one"
		wg.Go(func() {
			<-start
			b.order, b.err = s.Reserve(t.Context(), b.owner, b.seat, b.key)
		})
	}
	close(start)
	wg.Wait()
	for i := range buyers {
		must(t, buyers[i].err)
		assertBatchedHold(t, s, &buyers[i])
	}
}
