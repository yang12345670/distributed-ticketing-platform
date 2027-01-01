package events

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/segmentio/kafka-go"
)

func snapshot() Event {
	now := time.Now().UTC().Truncate(time.Microsecond)
	return Event{OrderID: fmt.Sprintf("test-%d", now.UnixNano()), Owner: "guest", SeatID: "A1",
		Price: 380, Status: "held", Version: 1, CreatedAt: now, ExpiresAt: now.Add(time.Minute)}
}

func TestSnapshotVersions(t *testing.T) {
	for _, status := range []string{"held", "paid", "cancelled", "expired", "unknown"} {
		for version := 0; version <= 3; version++ {
			e := snapshot()
			e.Status, e.Version = status, version
			want := map[string]int{"held": 1, "paid": 2, "cancelled": 2, "expired": 2}[status]
			if e.valid() != (want > 0 && version == want) {
				t.Fatalf("status=%s version=%d", status, version)
			}
		}
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func database(t *testing.T, id string) *sql.DB {
	t.Helper()
	dsn := os.Getenv("TEST_DSN")
	if dsn == "" {
		t.Skip("set TEST_DSN to a dedicated MySQL 8 test database")
	}
	cfg, err := mysql.ParseDSN(dsn)
	check(t, err)
	cfg.ParseTime = true
	cfg.Loc = time.UTC
	db, err := sql.Open("mysql", cfg.FormatDSN())
	check(t, err)
	t.Cleanup(func() { db.Close() })
	for _, stmt := range Schema {
		_, err := db.Exec(stmt)
		check(t, err)
	}
	t.Cleanup(func() {
		for _, name := range []string{"inbox", "order_projection", "outbox"} {
			if _, err := db.Exec("DELETE FROM "+name+" WHERE order_id=?", id); err != nil {
				t.Error(err)
			}
		}
	})
	return db
}

func appendEvent(t *testing.T, db *sql.DB, e Event) []byte {
	t.Helper()
	tx, err := db.Begin()
	check(t, err)
	defer tx.Rollback()
	check(t, Append(t.Context(), tx, e))
	check(t, tx.Commit())
	value, err := json.Marshal(e)
	check(t, err)
	return value
}

func count(t *testing.T, db *sql.DB, id, query string) int {
	t.Helper()
	var n int
	check(t, db.QueryRow("SELECT COUNT(*) FROM "+query, id).Scan(&n))
	return n
}

func assertPaid(t *testing.T, db *sql.DB, e Event) {
	t.Helper()
	var p Event
	check(t, db.QueryRow(`SELECT order_id,owner,seat_id,status,price,version,created_at,expires_at
		FROM order_projection WHERE order_id=?`, e.OrderID).Scan(&p.OrderID, &p.Owner, &p.SeatID, &p.Status, &p.Price, &p.Version, &p.CreatedAt, &p.ExpiresAt))
	if p != e {
		t.Fatalf("projection %+v, want %+v", p, e)
	}
	if n := count(t, db, e.OrderID, "inbox WHERE order_id=?"); n != 2 {
		t.Fatalf("%d inbox records, want 2", n)
	}
	if n := count(t, db, e.OrderID, "outbox WHERE order_id=? AND next_attempt IS NULL AND published_at IS NOT NULL"); n != 2 {
		t.Fatalf("%d delivered records, want 2", n)
	}
}

func TestRollbackAndReplay(t *testing.T) {
	e := snapshot()
	db := database(t, e.OrderID)
	ctx := t.Context()
	tx, err := db.Begin()
	check(t, err)
	check(t, Append(ctx, tx, e))
	check(t, tx.Rollback())
	if count(t, db, e.OrderID, "outbox WHERE order_id=?") != 0 {
		t.Fatal("rolled back event became visible")
	}

	held := appendEvent(t, db, e)
	e.Status, e.Version = "paid", 2
	paid := appendEvent(t, db, e)
	forged := e
	forged.Status = "expired"
	foreign, err := json.Marshal(forged)
	check(t, err)
	check(t, apply(ctx, db, foreign))
	if count(t, db, e.OrderID, "inbox WHERE order_id=?") != 0 {
		t.Fatal("accepted uncommitted snapshot")
	}

	// A crash after the DB commit but before the offset commit can replay a
	// message. A delayed producer can also publish v1 after v2.
	for _, v := range [][]byte{paid, paid, held, paid, held} {
		check(t, apply(ctx, db, v))
	}
	assertPaid(t, db, e)
}

func TestConsumerRollback(t *testing.T) {
	e := snapshot()
	db := database(t, e.OrderID)
	held := appendEvent(t, db, e)

	// A temporary table shadows the real projection on just this connection.
	// A write must now fail after inbox insertion and roll the whole tx back.
	db.SetMaxOpenConns(1)
	_, err := db.Exec("CREATE TEMPORARY TABLE order_projection (unavailable INT)")
	check(t, err)
	if err := apply(t.Context(), db, held); err == nil {
		t.Fatal("expected projection failure")
	}
	if count(t, db, e.OrderID, "inbox WHERE order_id=?") != 0 ||
		count(t, db, e.OrderID, "outbox WHERE order_id=? AND next_attempt IS NOT NULL") != 1 {
		t.Fatal("failed projection was acknowledged")
	}
	_, err = db.Exec("DROP TEMPORARY TABLE order_projection")
	check(t, err)
	check(t, apply(t.Context(), db, held))
	if count(t, db, e.OrderID, "order_projection WHERE order_id=? AND status='held'") != 1 {
		t.Fatal("projection was not retried")
	}
}

type unavailable struct{}

var errOffline = errors.New("injected broker outage")

func (unavailable) WriteMessages(context.Context, ...kafka.Message) error { return errOffline }

func TestKafkaRecovery(t *testing.T) {
	broker := os.Getenv("KAFKA_ADDR")
	if broker == "" {
		t.Skip("set KAFKA_ADDR to a dedicated Kafka test broker")
	}
	e := snapshot()
	db := database(t, e.OrderID)
	appendEvent(t, db, e)
	if _, err := publish(t.Context(), db, unavailable{}); !errors.Is(err, errOffline) {
		t.Fatalf("expected broker outage, got %v", err)
	}
	if count(t, db, e.OrderID, "outbox WHERE order_id=? AND published_at IS NULL AND next_attempt>UTC_TIMESTAMP(6)") != 1 {
		t.Fatal("failed send must remain pending under a lease")
	}
	e.Status, e.Version = "paid", 2
	appendEvent(t, db, e)

	// Restart the worker against a real Kafka topic after the failed send.
	// The new payment may overtake the original leased hold.
	topic := "ticketing." + e.OrderID
	t.Setenv("KAFKA_TOPIC", topic)
	defer func() {
		client := &kafka.Client{Addr: kafka.TCP(broker), Timeout: 5 * time.Second}
		_, err := client.DeleteTopics(t.Context(), &kafka.DeleteTopicsRequest{Topics: []string{topic}})
		if err != nil {
			t.Logf("delete test topic: %v", err)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Run(ctx, db, broker)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("worker failed to shut down")
		}
	}()
	for count(t, db, e.OrderID, "inbox WHERE order_id=?") < 2 {
		select {
		case <-ctx.Done():
			t.Fatal("timed out awaiting redelivery through Kafka")
		case <-time.After(100 * time.Millisecond):
		}
	}
	assertPaid(t, db, e)
}
