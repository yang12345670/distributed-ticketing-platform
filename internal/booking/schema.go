package booking

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/go-sql-driver/mysql"
	"ticketing/internal/events"
)

// Active seat ownership lives in one row per physical seat. Past orders are
// retained for replay and history. A session can have only one open checkout.
var schema = []string{
	`CREATE TABLE IF NOT EXISTS orders (
    id CHAR(32) PRIMARY KEY,
    owner CHAR(64) NOT NULL,
    request_id VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    seat_id VARCHAR(4) NOT NULL,
    status ENUM('held','cancelled','expired','paid') NOT NULL,
    price INT NOT NULL,
    version INT NOT NULL,
    expires_at DATETIME(6) NOT NULL,
    created_at DATETIME(6) NOT NULL,
    held_by CHAR(64) GENERATED ALWAYS AS (IF(status='held',owner,NULL)) VIRTUAL,
    UNIQUE(held_by), UNIQUE(owner,request_id),
    INDEX(status,expires_at)
 ) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS seats (
    id VARCHAR(4) PRIMARY KEY,
    order_id CHAR(32) UNIQUE,
    FOREIGN KEY (order_id) REFERENCES orders(id)
 ) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS payments (
    order_id CHAR(32) PRIMARY KEY,
    owner CHAR(64) NOT NULL,
    amount INT NOT NULL,
    currency CHAR(3) NOT NULL DEFAULT 'CNY',
    captured_at DATETIME(6) NULL,
    source ENUM('checkout','legacy') NOT NULL
 ) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS booking_migrations (
    name VARCHAR(64) PRIMARY KEY,
    applied_at DATETIME(6) NOT NULL
 ) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS reconciliation (
    id TINYINT PRIMARY KEY,
    next_scan DATETIME(6) NOT NULL,
    checkpoint JSON NOT NULL
 ) ENGINE=InnoDB`,
	`INSERT IGNORE INTO reconciliation VALUES(1,UTC_TIMESTAMP(6),JSON_OBJECT())`,
	`CREATE TABLE IF NOT EXISTS session_key (
    id TINYINT PRIMARY KEY, secret BINARY(32) NOT NULL
 ) ENGINE=InnoDB`,
	`INSERT IGNORE INTO session_key VALUES(1,RANDOM_BYTES(32))`,
}

// Record the one-time import in the same transaction as the legacy rows.
// A restart must never recreate a payment that disappeared after migration.
func migratePayments(ctx context.Context, tx *sql.Tx) error {
	r, err := tx.ExecContext(ctx, `INSERT IGNORE INTO booking_migrations (name,applied_at)
 VALUES('payments_v1',UTC_TIMESTAMP(6))`)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil || n == 0 {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO payments (order_id,owner,amount,source)
 SELECT id,owner,price,'legacy' FROM orders WHERE status='paid'`)
	return err
}

func Init(ctx context.Context, db *sql.DB) ([]byte, error) {
	for _, stmt := range append(schema, events.Schema...) {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return nil, err
		}
	}
	// Upgrade existing outboxes without changing the retry lease. Historical
	// rows receive the migration timestamp. Concurrent starters may race
	// on the same ADD COLUMN, in which case MySQL returns duplicate column.
	var exists int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.columns
 WHERE table_schema=DATABASE() AND table_name='outbox' AND column_name='enqueued_at'`).Scan(&exists); err != nil {
		return nil, err
	}
	if exists == 0 {
		_, err := db.ExecContext(ctx, "ALTER TABLE outbox ADD COLUMN enqueued_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)")
		var me *mysql.MySQLError
		if err != nil && (!errors.As(err, &me) || me.Number != 1060) {
			return nil, err
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err = migratePayments(ctx, tx); err != nil {
		return nil, err
	}
	for _, seat := range VenueSeats() {
		if _, err := tx.ExecContext(ctx, "INSERT IGNORE INTO seats(id) VALUES (?)", seat); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	var key []byte
	err = db.QueryRowContext(ctx, "SELECT secret FROM session_key WHERE id=1").Scan(&key)
	return key, err
}

// VenueSeats lists the required inventory. Load tests may add synthetic rows.
func VenueSeats() []string {
	seats := make([]string, 0, 96)
	for row := 'A'; row <= 'H'; row++ {
		for n := 1; n <= 12; n++ {
			seats = append(seats, fmt.Sprintf("%c%d", row, n))
		}
	}
	return seats
}
