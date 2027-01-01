// Package events delivers transactional order snapshots to Kafka and builds a
// durable read model. Replays never reserve seats or trigger another payment.
package events

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/go-sql-driver/mysql"
)

// Event includes the whole order so a terminal transition can arrive first.
type Event struct {
	OrderID   string    `json:"orderId"`
	Owner     string    `json:"owner"`
	SeatID    string    `json:"seatId"`
	Status    string    `json:"status"`
	Price     int       `json:"price"`
	Version   int       `json:"version"`
	ExpiresAt time.Time `json:"expiresAt"`
	CreatedAt time.Time `json:"createdAt"`
}

var Schema = []string{
	`CREATE TABLE IF NOT EXISTS outbox (
		id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
		order_id VARBINARY(128) NOT NULL,
		version INT NOT NULL,
		payload BLOB NOT NULL,
		next_attempt DATETIME(6) NULL,
		published_at DATETIME(6) NULL,
		UNIQUE KEY event_key (order_id, version),
		KEY due (next_attempt, id)
	) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS inbox (
		order_id VARBINARY(128) NOT NULL,
		version INT NOT NULL,
		processed_at DATETIME(6) NOT NULL,
		PRIMARY KEY (order_id, version)
	) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS order_projection (
		order_id VARBINARY(128) PRIMARY KEY,
		owner VARBINARY(128) NOT NULL,
		seat_id VARBINARY(128) NOT NULL,
		status VARCHAR(16) NOT NULL,
		price INT NOT NULL,
		version INT NOT NULL,
		expires_at DATETIME(6) NOT NULL,
		created_at DATETIME(6) NOT NULL,
		KEY history (owner,created_at)
	) ENGINE=InnoDB`,
}

// Append must run inside the same transaction as the order and seat changes.
func Append(ctx context.Context, tx *sql.Tx, e Event) error {
	if !e.valid() {
		return errors.New("invalid order snapshot")
	}
	value, err := json.Marshal(e)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO outbox (order_id,version,payload,next_attempt)
		VALUES (?,?,?,UTC_TIMESTAMP(6))`, e.OrderID, e.Version, value)
	return err
}

func (e Event) valid() bool {
	if e.OrderID == "" || e.Owner == "" || e.SeatID == "" || len(e.OrderID) > 128 ||
		len(e.Owner) > 128 || len(e.SeatID) > 128 || e.Price < 0 || e.CreatedAt.IsZero() || e.ExpiresAt.IsZero() {
		return false
	}
	switch e.Status {
	case "held":
		return e.Version == 1
	case "paid", "expired", "cancelled":
		return e.Version == 2
	}
	return false
}

func apply(ctx context.Context, db *sql.DB, payload []byte) error {
	var e Event
	if json.Unmarshal(payload, &e) != nil || !e.valid() {
		// A malformed record must not stall the partition. Legitimate snapshots
		// stay due for redelivery until a byte-identical copy is processed.
		log.Print("events: ignoring malformed Kafka order")
		return nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Only consume snapshots committed by this database. An old broker log
	// surviving a database reset cannot resurrect unrelated tickets.
	result, err := tx.ExecContext(ctx, `INSERT INTO inbox (order_id,version,processed_at)
		SELECT order_id,version,UTC_TIMESTAMP(6) FROM outbox
		WHERE order_id=? AND version=? AND payload=?`, e.OrderID, e.Version, payload)
	var duplicate *mysql.MySQLError
	if errors.As(err, &duplicate) && duplicate.Number == 1062 {
		return nil
	}
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n == 0 {
		return err
	}

	// All fields except status and version are immutable for an order.
	_, err = tx.ExecContext(ctx, `INSERT INTO order_projection
		(order_id,owner,seat_id,status,price,version,expires_at,created_at)
		VALUES (?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE
		status=IF(version < ?, ?, status), version=GREATEST(version, ?)`,
		e.OrderID, e.Owner, e.SeatID, e.Status, e.Price, e.Version, e.ExpiresAt.UTC(), e.CreatedAt.UTC(),
		e.Version, e.Status, e.Version)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE outbox SET next_attempt=NULL,
		published_at=COALESCE(published_at,UTC_TIMESTAMP(6)) WHERE order_id=? AND version=?`, e.OrderID, e.Version)
	if err != nil {
		return err
	}
	return tx.Commit()
}
