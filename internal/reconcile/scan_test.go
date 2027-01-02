package reconcile

import (
	"database/sql"
	"os"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	"ticketing/internal/booking"
)

func exec(t *testing.T, db *sql.DB, statement string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), statement, args...); err != nil {
		t.Fatal(err)
	}
}

// Use connection-local copies of the real schema for deliberate corruptions.
// This also isolates the checkpoint from other applications and test packages.
func fixture(t *testing.T, interpolate bool) *sql.DB {
	t.Helper()
	dsn := os.Getenv("TEST_DSN")
	if dsn == "" {
		t.Skip("set TEST_DSN for MySQL reconciliation tests")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.InterpolateParams = interpolate
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	if _, err = booking.Init(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"orders", "seats", "payments", "order_projection", "outbox", "inbox", "reconciliation"} {
		exec(t, db, "CREATE TEMPORARY TABLE fixture_copy LIKE "+name)
		if name == "seats" {
			exec(t, db, "INSERT INTO fixture_copy(id) SELECT id FROM seats")
		}
		exec(t, db, "ALTER TABLE fixture_copy RENAME TO "+name)
	}
	exec(t, db, "INSERT INTO reconciliation VALUES (1,UTC_TIMESTAMP(6),JSON_OBJECT())")
	exec(t, db, `INSERT INTO orders (id,owner,seat_id,request_id,status,price,version,expires_at,created_at)
 VALUES ('a','owner-a','A1','a','paid',380,2,UTC_TIMESTAMP(6)+INTERVAL 1 HOUR,UTC_TIMESTAMP(6)),
 ('b','owner-b','A2','b','expired',380,2,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6)),
 ('c','owner-c','A3','c','held',380,1,UTC_TIMESTAMP(6)+INTERVAL 1 HOUR,UTC_TIMESTAMP(6)),
 ('d','owner-d','A1','d','cancelled',380,2,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))`)
	exec(t, db, "UPDATE seats SET order_id=IF(id='A1','a','c') WHERE id IN ('A1','A3')")
	exec(t, db, "INSERT INTO payments VALUES ('a','owner-a',380,'CNY',UTC_TIMESTAMP(6),'checkout')")
	exec(t, db, "INSERT INTO outbox(order_id,version,payload) SELECT id,version,'fixture' FROM orders")
	exec(t, db, "INSERT INTO inbox SELECT id,version,UTC_TIMESTAMP(6) FROM orders")
	exec(t, db, "INSERT INTO order_projection SELECT id,owner,seat_id,status,price,version,expires_at,created_at FROM orders")
	return db
}

func full(t *testing.T, db *sql.DB) Report {
	t.Helper()
	r, err := Full(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestFullReconciliation(t *testing.T) {
	db := fixture(t, true)
	r := full(t, db)
	if !r.Clean() || r.Orders != 4 || r.Payments != 1 || r.Seats != 96 || r.Projections != 4 {
		t.Fatalf("clean baseline: %+v", r)
	}
	exec(t, db, "UPDATE payments SET amount=1 WHERE order_id='a'")
	exec(t, db, "UPDATE order_projection SET status='expired' WHERE order_id='a'")
	exec(t, db, "UPDATE seats SET order_id='b' WHERE id='A1'")
	exec(t, db, "UPDATE orders SET version=3 WHERE id='d'")
	exec(t, db, "DELETE FROM inbox WHERE order_id='b'")
	r = full(t, db)
	if r.Clean() {
		t.Fatal("missed corrupt records")
	}
	for _, category := range []string{order, inventory, payment, delivery, ticket} {
		if r.Findings[category] == 0 {
			t.Errorf("missed %s in %+v", category, r)
		}
	}
	again := full(t, db)
	if again.Clean() || again.Findings[payment] != 1 {
		t.Fatal("full audit changed the inconsistent records")
	}
}

func TestMissingOrOrphanRecords(t *testing.T) {
	db := fixture(t, false)
	exec(t, db, "DELETE FROM orders WHERE id='a'")
	exec(t, db, "DELETE FROM seats WHERE id='H12'")
	exec(t, db, "DELETE FROM order_projection WHERE order_id='b'")
	exec(t, db, "DELETE FROM outbox WHERE order_id='d'")
	exec(t, db, "UPDATE orders SET expires_at=UTC_TIMESTAMP(6)-INTERVAL 2 MINUTE WHERE id='c'")
	r := full(t, db)
	var reasons []string
	for _, example := range r.Examples {
		reasons = append(reasons, example.Reason)
	}
	for _, want := range []string{"missing_venue_seat", "orphan_payment", "stray_claim", "orphan_projection", "overdue_hold", "missing_projection", "missing_event"} {
		if !strings.Contains(strings.Join(reasons, ","), want) {
			t.Errorf("missing %s in %v", want, reasons)
		}
	}
}

func TestCheckpointAndDeliveryGrace(t *testing.T) {
	db := fixture(t, true)
	exec(t, db, "DELETE FROM inbox WHERE order_id='a'")
	exec(t, db, "UPDATE order_projection SET status='held',version=1 WHERE order_id='a'")
	exec(t, db, "UPDATE outbox SET next_attempt=UTC_TIMESTAMP(6) WHERE order_id='a'")
	step := func() (State, bool) {
		t.Helper()
		s, ok, err := Step(t.Context(), db, 60, 60, 2)
		if err != nil {
			t.Fatal(err)
		}
		return s, ok
	}
	first, done := step()
	if done || first.Current.Orders != 2 || first.Current.Pending != 1 || len(first.Current.Findings) != 0 {
		t.Fatalf("first page: %+v", first)
	}
	// Appending a higher ID while scanning must not extend this sweep.
	exec(t, db, "INSERT INTO order_projection VALUES ('z','orphan','B1','paid',380,2,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))")
	waiting, done := step()
	if done || waiting.Current.Orders != 2 || waiting.CheckedAt != first.CheckedAt {
		t.Fatalf("duplicate work before next scan: %+v", waiting)
	}
	for range 48 {
		exec(t, db, "UPDATE reconciliation SET next_scan=UTC_TIMESTAMP(6)")
		waiting, done = step()
	}
	if !done || waiting.Last == nil || !waiting.Last.Clean() || waiting.Last.Pending != 1 || waiting.Last.Orders != 4 || waiting.Last.Seats != 96 || waiting.Last.Payments != 1 || waiting.Last.Projections != 4 {
		t.Fatalf("bad sweep: %+v", waiting.Last)
	}
	if r := full(t, db); r.Findings[delivery] != 1 || r.Findings[ticket] != 1 {
		t.Fatalf("strict check must flag pending delivery: %+v", r)
	}
	exec(t, db, "UPDATE outbox SET enqueued_at=CURRENT_TIMESTAMP(6)-INTERVAL 2 MINUTE WHERE order_id='a'")
	exec(t, db, "UPDATE reconciliation SET next_scan=UTC_TIMESTAMP(6)")
	aged, done := step()
	if done || len(aged.NewExamples) != 1 || aged.Current.Pending != 0 || aged.Current.Findings[delivery] != 1 || aged.Last == nil || !aged.Last.Clean() {
		t.Fatalf("overdue delivery: %+v", aged)
	}
}

func TestBoundedExamples(t *testing.T) {
	var r Report
	for range 1000 {
		r.note(ticket, "missing_projection", "a", "A1")
	}
	if len(r.Examples) != 3 || r.Findings[ticket] != 1000 {
		t.Fatal(r)
	}
}
