package booking

import (
	"crypto/rand"
	"database/sql"
	"os"
	"testing"
	"time"
)

func checkoutStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("TEST_DSN")
	if dsn == "" {
		t.Skip("set TEST_DSN for payment ledger tests")
	}
	db, err := sql.Open("mysql", dsn)
	must(t, err)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	_, err = Init(t.Context(), db)
	must(t, err)
	return &Store{DB: db, HoldTTL: time.Minute}
}

func TestCaptureAtomicityAndReplay(t *testing.T) {
	s := checkoutStore(t)
	user := owner(t, s)
	ctx := t.Context()
	o, err := s.claim(ctx, rand.Text(), user, "F6", "capture")
	must(t, err)
	// Payment is inserted before the outbox. A failed final insert must
	// leave no receipt and the original order must still be payable.
	_, err = s.DB.Exec("INSERT INTO outbox(order_id,version,payload) VALUES (?,2,'fixture')", o.ID)
	must(t, err)
	if _, err = s.Finish(ctx, user, o.ID, "paid"); err == nil {
		t.Fatal("expected duplicate outbox key")
	}
	if count(t, s, "payments WHERE order_id=?", o.ID) != 0 || count(t, s, "orders WHERE id=? AND status='held' AND version=1", o.ID) != 1 {
		t.Fatal("partial payment after failed commit")
	}
	_, err = s.DB.Exec("DELETE FROM outbox WHERE order_id=? AND version=2", o.ID)
	must(t, err)
	for i := range 2 {
		paid, err := s.Finish(ctx, user, o.ID, "paid")
		must(t, err)
		if paid.Status != "paid" || paid.Replayed != (i == 1) {
			t.Fatal("incorrect payment result")
		}
	}
	if count(t, s, `payments WHERE order_id=? AND amount=? AND owner=? AND currency='CNY' AND captured_at IS NOT NULL AND source='checkout'`, o.ID, Price, user) != 1 || count(t, s, "outbox WHERE order_id=?", o.ID) != 2 {
		t.Fatal("payment replay duplicated or lost a receipt")
	}
}

func TestLegacyPaymentMigrationRunsOnce(t *testing.T) {
	s := checkoutStore(t)
	ctx := t.Context()
	user := owner(t, s)
	o, err := s.claim(ctx, rand.Text(), user, "F7", "legacy")
	must(t, err)
	_, err = s.Finish(ctx, user, o.ID, "paid")
	must(t, err)
	// Shadow only the new tables on this one connection so the migration
	// marker and immutable checkout records in the test database are safe.
	for _, table := range []string{"payments", "booking_migrations"} {
		_, err = s.DB.Exec("CREATE TEMPORARY TABLE fixture_copy LIKE " + table)
		must(t, err)
		_, err = s.DB.Exec("ALTER TABLE fixture_copy RENAME TO " + table)
		must(t, err)
		t.Cleanup(func() {
			_, err := s.DB.Exec("DROP TEMPORARY TABLE " + table)
			if err != nil {
				t.Error(err)
			}
		})
	}
	migrate := func() {
		tx, err := s.DB.BeginTx(ctx, nil)
		must(t, err)
		defer tx.Rollback()
		must(t, migratePayments(ctx, tx))
		must(t, tx.Commit())
	}
	migrate()
	if count(t, s, "payments WHERE order_id=? AND source='legacy' AND captured_at IS NULL AND amount=? AND owner=?", o.ID, Price, user) != 1 {
		t.Fatal("legacy payment not imported")
	}
	_, err = s.DB.Exec("DELETE FROM payments WHERE order_id=?", o.ID)
	must(t, err)
	migrate()
	if count(t, s, "payments WHERE order_id=?", o.ID) != 0 {
		t.Fatal("restart concealed a missing payment")
	}
}
