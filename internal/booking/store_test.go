package booking

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func testStore(t *testing.T) *Store {
	t.Helper()
	dsn, addr := os.Getenv("TEST_DSN"), os.Getenv("REDIS_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("set TEST_DSN and REDIS_ADDR for integration tests")
	}
	db, err := sql.Open("mysql", dsn)
	must(t, err)
	db.SetMaxOpenConns(16)
	c := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD"), DB: 14})
	t.Cleanup(func() { c.Close(); db.Close() })
	_, err = Init(t.Context(), db)
	must(t, err)
	return &Store{DB: db, Redis: c, HoldTTL: time.Minute}
}

func owner(t *testing.T, s *Store) string {
	id := rand.Text()
	t.Cleanup(func() {
		for _, stmt := range []string{
			"UPDATE seats SET order_id=NULL WHERE order_id IN (SELECT id FROM orders WHERE owner=?)",
			"DELETE FROM outbox WHERE order_id IN (SELECT id FROM orders WHERE owner=?)",
			"DELETE FROM payments WHERE order_id IN (SELECT id FROM orders WHERE owner=?)",
			"DELETE FROM orders WHERE owner=?",
		} {
			if _, err := s.DB.Exec(stmt, id); err != nil {
				t.Error(err)
			}
		}
	})
	return id
}

func count(t *testing.T, s *Store, query string, args ...any) int {
	t.Helper()
	var n int
	must(t, s.DB.QueryRow("SELECT COUNT(*) FROM "+query, args...).Scan(&n))
	return n
}

func TestLastSeat(t *testing.T) {
	for _, bypass := range []bool{false, true} {
		t.Run(fmt.Sprintf("redisLost=%v", bypass), func(t *testing.T) {
			s := testStore(t)
			ctx := t.Context()
			var wg sync.WaitGroup
			start := make(chan struct{})
			winners := make(chan Order, 64)
			for i := range 64 {
				user := owner(t, s)
				wg.Go(func() {
					<-start
					var o Order
					var err error
					if bypass {
						// Simulate all guards expiring before any transaction commits.
						o, err = s.claim(ctx, rand.Text(), user, "G9", fmt.Sprint(i))
					} else {
						o, err = s.Reserve(ctx, user, "G9", "")
					}
					if err == nil {
						winners <- o
					} else if !errors.Is(err, ErrConflict) {
						t.Error(err)
					}
				})
			}
			close(start)
			wg.Wait()
			if len(winners) != 1 || count(t, s, "orders WHERE seat_id='G9' AND status='held'") != 1 {
				t.Fatalf("%d winners", len(winners))
			}
			winner := <-winners
			if count(t, s, "seats WHERE id='G9' AND order_id=?", winner.ID) != 1 {
				t.Fatal("seat ownership mismatch")
			}
			if count(t, s, "outbox WHERE order_id=?", winner.ID) != 1 {
				t.Fatal("expected exactly one event")
			}
		})
	}
}

func TestGuardOwnership(t *testing.T) {
	s := testStore(t)
	key := []string{"ticket:seat:" + rand.Text()}
	ctx := t.Context()
	must(t, s.Redis.SetNX(ctx, key[0], "new", 5*time.Second).Err())
	must(t, release.Run(ctx, s.Redis, key, "old").Err())
	if v, err := s.Redis.Get(ctx, key[0]).Result(); err != nil || v != "new" {
		t.Fatalf("new lease lost: %q %v", v, err)
	}
	must(t, release.Run(ctx, s.Redis, key, "new").Err())
}

func TestCheckoutRace(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	user := owner(t, s)
	o, err := s.Reserve(ctx, user, "B2", "first")
	must(t, err)
	replay, err := s.Reserve(ctx, user, "B2", "first")
	must(t, err)
	if o != replay {
		t.Fatal("reservation retry returned a different order")
	}
	for _, key := range []string{"first", "second"} {
		if _, err := s.Reserve(ctx, user, "B3", key); !errors.Is(err, ErrConflict) {
			t.Fatalf("second hold: %v", err)
		}
	}
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Go(func() {
			action := []string{"paid", "cancelled"}[i%2]
			got, err := s.Finish(ctx, user, o.ID, action)
			if err == nil && got.Status != action || err != nil && !errors.Is(err, ErrState) {
				t.Errorf("finish %s: %+v %v", action, got, err)
			}
		})
	}
	wg.Wait()
	orders, err := s.List(ctx, user)
	must(t, err)
	if len(orders) != 1 || count(t, s, "outbox WHERE order_id=?", o.ID) != 2 {
		t.Fatal("duplicate order or event")
	}
	expected := map[string]int{"paid": 1, "cancelled": 0}
	n, valid := expected[orders[0].Status]
	if !valid || count(t, s, "seats WHERE order_id=?", o.ID) != n {
		t.Fatalf("seat inconsistent: %+v", orders[0])
	}
}

func TestExpirationAfterRestart(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	for i, latePayment := range []bool{false, true} {
		user := owner(t, s)
		seat := fmt.Sprintf("B%d", i+6)
		o, err := s.Reserve(ctx, user, seat, "")
		must(t, err)
		_, err = s.DB.Exec("UPDATE orders SET expires_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?", o.ID)
		must(t, err)
		restarted := testStore(t)
		if latePayment {
			if _, err := restarted.Finish(ctx, user, o.ID, "paid"); !errors.Is(err, ErrState) {
				t.Fatalf("late payment: %v", err)
			}
		}
		_, sweepErr := restarted.Expire(ctx)
		must(t, sweepErr)
		if count(t, s, "orders WHERE id=? AND status='expired'", o.ID) != 1 {
			t.Fatal("hold did not expire")
		}
		next, err := restarted.Reserve(ctx, user, seat, "")
		must(t, err)
		_, err = s.Finish(ctx, user, o.ID, "expired")
		must(t, err)
		if count(t, s, "seats WHERE order_id=?", next.ID) != 1 {
			t.Fatal("old expiry freed a new hold")
		}
	}
}

func TestOutboxFailureRollsBackSeat(t *testing.T) {
	s := testStore(t)
	user := owner(t, s)
	id := rand.Text()
	// Force an outbox key collision at the final statement of the transaction.
	_, err := s.DB.Exec("INSERT INTO outbox(order_id,version,payload) VALUES (?,1,'fixture')", id)
	must(t, err)
	defer s.DB.Exec("DELETE FROM outbox WHERE order_id=?", id)
	if _, err := s.claim(context.Background(), id, user, "A7", "test"); err == nil {
		t.Fatal("expected transaction failure")
	}
	if count(t, s, "orders WHERE id=?", id) != 0 || count(t, s, "seats WHERE id='A7' AND order_id IS NULL") != 1 {
		t.Fatal("partial transaction committed")
	}
}

func TestRetryAcrossGuardAndCancellation(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	user := owner(t, s)
	held, err := s.Reserve(ctx, user, "D7", "retry-me")
	must(t, err)
	// Model a committed request whose Redis unlock is still in flight.
	key := []string{"ticket:seat:D7"}
	guard := rand.Text()
	ok, err := s.Redis.SetNX(ctx, key[0], guard, 5*time.Second).Result()
	must(t, err)
	if !ok {
		t.Fatal("could not establish guard")
	}
	retry, err := s.Reserve(ctx, user, "D7", "retry-me")
	must(t, err)
	if retry.ID != held.ID {
		t.Fatal("committed hold not replayed under guard")
	}
	if _, err := s.Reserve(ctx, owner(t, s), "D7", "retry-me"); !errors.Is(err, ErrConflict) {
		t.Fatalf("foreign retry: %v", err)
	}
	must(t, release.Run(ctx, s.Redis, key, guard).Err())
	_, err = s.Finish(ctx, user, held.ID, "cancelled")
	must(t, err)
	retry, err = s.Reserve(ctx, user, "D7", "retry-me")
	must(t, err)
	if retry.ID != held.ID || retry.Status != "cancelled" || count(t, s, "seats WHERE id='D7' AND order_id IS NULL") != 1 {
		t.Fatalf("retry restored a cancelled seat: %+v", retry)
	}
}
