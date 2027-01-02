package booking

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"ticketing/internal/events"
)

const expiryBatchSize = 128

// Expire drains a backlog without waiting for another timer tick between full
// batches. Each transaction releases its locks before the next batch starts.
// The count includes only committed releases, even if a later batch fails.
func (s *Store) Expire(ctx context.Context) (int, error) {
	total := 0
	for {
		n, err := s.ExpireBatch(ctx)
		total += n
		if err != nil || n < expiryBatchSize {
			return total, err
		}
	}
}

// ExpireBatch returns the number of committed expirations. Concurrent workers
// skip orders locked by other replicas or by a payment or cancellation.
func (s *Store) ExpireBatch(ctx context.Context) (int, error) {
	return retryDeadlock(ctx, func() (int, error) { return s.expireOnce(ctx) })
}

func (s *Store) expireOnce(ctx context.Context) (int, error) {
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	// Use the (status,expires_at) index and database clock. The worker only
	// needs the order snapshot, so it does not query the ticket projection.
	rows, err := tx.QueryContext(ctx, `SELECT `+fields+`,FALSE FROM orders o
 WHERE o.status='held' AND o.expires_at<=UTC_TIMESTAMP(6)
 ORDER BY o.expires_at LIMIT ? FOR UPDATE SKIP LOCKED`, expiryBatchSize)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var ids []any
	var batch []events.Event
	for rows.Next() {
		o, err := scan(rows)
		if err != nil {
			return 0, err
		}
		o.Status, o.version = "expired", o.version+1
		ids = append(ids, o.ID)
		batch = append(batch, o.event())
	}
	if err := rows.Err(); err != nil || len(batch) == 0 {
		return 0, err
	}

	// Only the current owner can release a seat. Each match must change
	// exactly two rows. Any mismatch rolls the entire transaction back.
	in := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	res, err := tx.ExecContext(ctx, `UPDATE orders o FORCE INDEX (PRIMARY) STRAIGHT_JOIN seats s
 ON s.id=o.seat_id AND s.order_id=o.id
 SET o.status='expired', o.version=o.version+1, s.order_id=NULL
 WHERE o.id IN (`+in+`) AND o.status='held' AND o.expires_at<=UTC_TIMESTAMP(6)`, ids...)
	if err != nil {
		return 0, err
	}
	changed, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if changed != 2*int64(len(batch)) {
		return 0, fmt.Errorf("expiry expected %d order and seat changes, got %d", 2*len(batch), changed)
	}
	if err = events.AppendBatch(ctx, tx, batch); err != nil {
		return 0, err
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return len(batch), nil
}
