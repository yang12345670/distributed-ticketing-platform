// Package events delivers transactional order snapshots to Kafka and builds a
// durable read model. Replays never reserve seats or trigger another payment.
package events

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"ticketing/internal/telemetry"
	"time"
)

// Event includes the whole order so a terminal transition can arrive first.
type Event struct {
	Traceparent string    `json:"traceparent,omitempty"`
	OrderID     string    `json:"orderId"`
	Owner       string    `json:"owner"`
	SeatID      string    `json:"seatId"`
	Status      string    `json:"status"`
	Price       int       `json:"price"`
	Version     int       `json:"version"`
	ExpiresAt   time.Time `json:"expiresAt"`
	CreatedAt   time.Time `json:"createdAt"`
}

var Schema = []string{
	`CREATE TABLE IF NOT EXISTS outbox (
		id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
		order_id VARBINARY(128) NOT NULL,
		version INT NOT NULL,
		payload BLOB NOT NULL,
		enqueued_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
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
		created_at DATETIME(6) NOT NULL
	) ENGINE=InnoDB`,
}

// Append must run inside the same transaction as the order and seat changes.
func Append(ctx context.Context, tx *sql.Tx, e Event) error {
	return AppendBatch(ctx, tx, []Event{e})
}

// AppendBatch writes the snapshots in one statement in the caller's transaction.
func AppendBatch(ctx context.Context, tx *sql.Tx, batch []Event) error {
	if len(batch) == 0 {
		return nil
	}
	args := make([]any, 0, 3*len(batch))
	for _, e := range batch {
		if !e.valid() {
			return errors.New("invalid order snapshot")
		}
		if e.Traceparent == "" {
			e.Traceparent = telemetry.Parent(ctx)
		}
		value, err := json.Marshal(e)
		if err != nil {
			return err
		}
		args = append(args, e.OrderID, e.Version, value)
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO outbox (order_id,version,payload,next_attempt) VALUES `+
		repeated("(?,?,?,UTC_TIMESTAMP(6))", len(batch)), args...)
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

// repeated joins server-side parameter lists. Only the number of placeholders
// varies; payloads and order data always use bound parameters.
func repeated(tuple string, count int) string {
	return strings.TrimSuffix(strings.Repeat(tuple+",", count), ",")
}

// apply writes all matching snapshots and acknowledges them atomically. Kafka
// deliveries may be duplicated, out of order, or from an old database.
func apply(ctx context.Context, db *sql.DB, payloads ...[]byte) error {
	byPayload := make(map[string]Event, len(payloads))
	pairs := make([]any, 0, 2*len(payloads))
	for _, payload := range payloads {
		if _, seen := byPayload[string(payload)]; seen {
			continue
		}
		var e Event
		if json.Unmarshal(payload, &e) != nil || !e.valid() {
			log.Print("events: ignoring malformed Kafka order")
			continue
		}
		byPayload[string(payload)] = e
		pairs = append(pairs, e.OrderID, e.Version)
	}
	if len(pairs) == 0 {
		return nil
	}

	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Resolve event keys without locks. Concurrent deliveries must
	// then lock outbox rows in PRIMARY order.
	// Locking directly via (order_id, version) inverts the order for random
	// order IDs and can deadlock with the relay on the same batch.
	keys, err := tx.QueryContext(ctx, `SELECT id FROM outbox FORCE INDEX (event_key)
    WHERE (order_id,version) IN (`+repeated("(?,?)", len(pairs)/2)+")", pairs...)
	if err != nil {
		return err
	}
	defer keys.Close()
	var candidates []any
	for keys.Next() {
		var id uint64
		if err := keys.Scan(&id); err != nil {
			return err
		}
		candidates = append(candidates, id)
	}
	if err := keys.Err(); err != nil || len(candidates) == 0 {
		return err
	}

	// Recheck the lease and the exact payload under lock. Concurrent replays
	// can safely race with the nonlocking candidate lookup above.
	rows, err := tx.QueryContext(ctx, `SELECT o.id,o.order_id,o.version,o.payload
  FROM outbox o FORCE INDEX (PRIMARY)
  LEFT JOIN inbox i ON i.order_id=o.order_id AND i.version=o.version
  WHERE o.id IN (`+repeated("?", len(candidates))+`)
  AND o.next_attempt IS NOT NULL AND i.order_id IS NULL ORDER BY o.id FOR UPDATE`, candidates...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids, inbox, snapshots []any
	for rows.Next() {
		var id uint64
		var orderID string
		var version int
		var payload []byte
		if err := rows.Scan(&id, &orderID, &version, &payload); err != nil {
			return err
		}
		e, ok := byPayload[string(payload)]
		if !ok || e.OrderID != orderID || e.Version != version {
			continue
		}
		ids = append(ids, id)
		inbox = append(inbox, orderID, version)
		snapshots = append(snapshots, orderID, e.Owner, e.SeatID, e.Status, e.Price, version,
			e.ExpiresAt.UTC(), e.CreatedAt.UTC())
	}
	if err := rows.Err(); err != nil {
		return err
	}
	n := len(ids)
	if n == 0 {
		return nil
	}

	_, err = tx.ExecContext(ctx, `INSERT INTO inbox (order_id,version,processed_at) VALUES `+
		repeated("(?,?,UTC_TIMESTAMP(6))", n), inbox...)
	if err != nil {
		return err
	}
	// All fields except status and version are immutable for an order.
	_, err = tx.ExecContext(ctx, `INSERT INTO order_projection
		(order_id,owner,seat_id,status,price,version,expires_at,created_at) VALUES `+
		repeated("(?,?,?,?,?,?,?,?)", n)+` AS incoming ON DUPLICATE KEY UPDATE
		status=IF(order_projection.version < incoming.version, incoming.status, order_projection.status),
		version=GREATEST(order_projection.version, incoming.version)`, snapshots...)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE outbox SET next_attempt=NULL,
		published_at=COALESCE(published_at,UTC_TIMESTAMP(6)) WHERE id IN (`+repeated("?", n)+")", ids...)
	if err != nil {
		return err
	}
	return tx.Commit()
}
