// Package reconcile checks independent booking records without modifying them.
package reconcile

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"ticketing/internal/booking"
)

const (
	order     = "order"
	inventory = "inventory"
	payment   = "payment"
	delivery  = "delivery"
	ticket    = "ticket"
)

// Findings count failing checks. One order can fail several checks.
type Report struct {
	StartedAt   time.Time        `json:"startedAt"`
	CompletedAt time.Time        `json:"completedAt,omitzero"`
	Orders      int64            `json:"orders"`
	Seats       int64            `json:"seats"`
	Payments    int64            `json:"payments"`
	Projections int64            `json:"projections"`
	Pending     int64            `json:"pending"`
	Findings    map[string]int64 `json:"findings"`
	Examples    []Example        `json:"examples,omitempty"`
}

// Examples contain only internal record keys and fixed diagnostic strings.
type Example struct {
	Category string `json:"category"`
	Reason   string `json:"reason"`
	OrderID  string `json:"orderId,omitempty"`
	SeatID   string `json:"seatId,omitempty"`
}

func (r Report) Clean() bool {
	return !r.CompletedAt.IsZero() && len(r.Findings) == 0
}

func (r *Report) note(category, reason, id, seat string) {
	if reason == "" {
		return
	}
	if r.Findings == nil {
		r.Findings = make(map[string]int64)
	}
	r.Findings[category]++
	if r.Findings[category] <= 3 {
		r.Examples = append(r.Examples, Example{category, reason, id, seat})
	}
}

type cursor struct {
	After   []byte `json:"after,omitempty"`
	Through []byte `json:"through,omitempty"`
	Done    bool   `json:"done,omitempty"`
}

type sweep struct {
	MissingSeats map[string]bool `json:"missingSeats,omitempty"`
	Report
	OrdersCursor      cursor `json:"ordersCursor"`
	SeatsCursor       cursor `json:"seatsCursor"`
	PaymentsCursor    cursor `json:"paymentsCursor"`
	ProjectionsCursor cursor `json:"projectionsCursor"`
}

// Use a key range on the driving table and primary or unique key lookups on
// related tables. Put the CAST on the lookup value, never on the indexed key.
// An older held projection may remain visible until Kafka delivers version 2.
const checkOrders = `SELECT o.id,o.seat_id,
 CASE
  WHEN o.id='' OR o.owner='' OR o.status='' OR o.version<>IF(o.status='held',1,2) OR o.price<=0 THEN 'invalid_order'
  WHEN o.status='held' AND TIMESTAMPDIFF(MICROSECOND,o.expires_at,?)>=?*1000000 THEN 'overdue_hold'
  ELSE '' END,
 CASE
  WHEN s.id IS NULL THEN 'missing_seat'
  WHEN o.status IN ('held','paid') AND NOT(s.order_id <=> o.id) THEN 'missing_claim'
  WHEN o.status IN ('expired','cancelled') AND s.order_id=o.id THEN 'unreleased_claim'
  ELSE '' END,
 CASE
  WHEN o.status='paid' AND m.order_id IS NULL THEN 'missing_payment'
  WHEN o.status<>'paid' AND m.order_id IS NOT NULL THEN 'unexpected_payment'
  WHEN m.order_id IS NOT NULL AND (CAST(m.owner AS BINARY)<>CAST(o.owner AS BINARY) OR m.amount<>o.price
   OR CAST(m.currency AS BINARY)<>'CNY' OR (m.source='checkout')<>(m.captured_at IS NOT NULL))
   THEN 'payment_mismatch'
  ELSE '' END,
 CASE
  WHEN x.order_id IS NULL THEN 'missing_event'
  WHEN x.next_attempt IS NULL AND i.order_id IS NULL THEN 'missing_receipt'
  WHEN x.next_attempt IS NOT NULL AND i.order_id IS NOT NULL THEN 'unacknowledged_receipt'
  WHEN x.next_attempt IS NOT NULL AND (?=0 OR TIMESTAMPDIFF(MICROSECOND,x.enqueued_at,?)>=?*1000000) THEN 'overdue_delivery'
  WHEN x.next_attempt IS NOT NULL THEN 'pending'
  ELSE '' END,
 CASE
  WHEN p.order_id IS NULL THEN IF(x.next_attempt IS NULL OR i.order_id IS NOT NULL,'missing_projection','')
  WHEN p.owner<>CAST(o.owner AS BINARY) OR p.seat_id<>CAST(o.seat_id AS BINARY) OR p.price<>o.price
   OR p.created_at<>o.created_at OR p.expires_at<>o.expires_at THEN 'projection_mismatch'
  WHEN p.version=o.version AND p.status=o.status THEN IF(i.order_id IS NULL,'unconfirmed_projection','')
  WHEN x.next_attempt IS NOT NULL AND i.order_id IS NULL AND o.version=2 AND p.version=1 AND p.status='held' THEN ''
  ELSE 'wrong_ticket_state' END
 FROM orders o FORCE INDEX (PRIMARY)
 LEFT JOIN seats s ON s.id=o.seat_id
 LEFT JOIN payments m ON m.order_id=o.id
 LEFT JOIN outbox x ON x.order_id=CAST(o.id AS BINARY) AND x.version=o.version
 LEFT JOIN inbox i ON i.order_id=CAST(o.id AS BINARY) AND i.version=o.version
 LEFT JOIN order_projection p ON p.order_id=CAST(o.id AS BINARY)
 WHERE o.id>? AND o.id<=? ORDER BY o.id LIMIT ?`

// Reverse checks catch rows absent from the order-driven scan, including a
// second seat pointing at an unrelated order and tickets for deleted orders.
const checkSeats = `SELECT s.id,COALESCE(s.order_id,''),s.id,
 IF(s.order_id IS NOT NULL AND (o.id IS NULL OR o.seat_id<>s.id),'stray_claim','')
 FROM seats s FORCE INDEX (PRIMARY) LEFT JOIN orders o ON o.id=s.order_id
 WHERE s.id>? AND s.id<=? ORDER BY s.id LIMIT ?`
const checkPayments = `SELECT m.order_id,m.order_id,'',IF(o.id IS NULL,'orphan_payment','')
 FROM payments m FORCE INDEX (PRIMARY) LEFT JOIN orders o ON o.id=m.order_id
 WHERE m.order_id>? AND m.order_id<=? ORDER BY m.order_id LIMIT ?`
const checkProjections = `SELECT p.order_id,p.order_id,p.seat_id,
 IF(o.id IS NULL OR CAST(o.id AS BINARY)<>p.order_id,'orphan_projection','')
 FROM order_projection p FORCE INDEX (PRIMARY)
 LEFT JOIN orders o ON o.id=CAST(p.order_id AS CHAR CHARACTER SET ascii)
 WHERE p.order_id>? AND p.order_id<=? ORDER BY p.order_id LIMIT ?`

func (s *sweep) page(ctx context.Context, tx *sql.Tx, utc, local time.Time, grace, limit int) (bool, error) {
	if s.StartedAt.IsZero() {
		// Freeze the high keys so a continuous stream of new orders can
		// never prevent this sweep from completing and revisiting old rows.
		err := tx.QueryRowContext(ctx, `SELECT (SELECT MAX(id) FROM orders),
 (SELECT MAX(id) FROM seats),(SELECT MAX(order_id) FROM payments),
 (SELECT MAX(order_id) FROM order_projection)`).Scan(
			&s.OrdersCursor.Through, &s.SeatsCursor.Through, &s.PaymentsCursor.Through, &s.ProjectionsCursor.Through)
		if err != nil {
			return false, err
		}
		s.StartedAt = utc
		s.Findings = make(map[string]int64)
		s.MissingSeats = make(map[string]bool)
		for _, seat := range booking.VenueSeats() {
			s.MissingSeats[seat] = true
		}
	}
	complete := true
	for _, src := range []struct {
		pos             *cursor
		count           *int64
		category, query string
	}{
		{&s.OrdersCursor, &s.Orders, order, checkOrders},
		{&s.SeatsCursor, &s.Seats, inventory, checkSeats},
		{&s.PaymentsCursor, &s.Payments, payment, checkPayments},
		{&s.ProjectionsCursor, &s.Projections, ticket, checkProjections},
	} {
		if src.pos.Done {
			continue
		}
		args := []any{string(src.pos.After), string(src.pos.Through), limit}
		// Include a corrupt empty primary key on the first page only.
		if *src.count == 0 {
			src.query = strings.Replace(src.query, ">? AND", ">=? AND", 1)
		}
		if src.category == order {
			args = append([]any{utc, grace, grace, local, grace}, args...)
		}
		rows, err := tx.QueryContext(ctx, src.query, args...)
		if err != nil {
			return false, fmt.Errorf("scan %s: %w", src.category, err)
		}
		n := 0
		for rows.Next() {
			var key, id, seat, reason string
			if src.category == order {
				var claim, capture, event, projection string
				err = rows.Scan(&id, &seat, &reason, &claim, &capture, &event, &projection)
				key = id
				s.note(inventory, claim, id, seat)
				s.note(payment, capture, id, seat)
				if event == "pending" {
					s.Pending++
				} else {
					s.note(delivery, event, id, seat)
				}
				s.note(ticket, projection, id, seat)
			} else {
				err = rows.Scan(&key, &id, &seat, &reason)
			}
			if err != nil {
				rows.Close()
				return false, err
			}
			if src.category == inventory {
				delete(s.MissingSeats, seat)
			}
			s.note(src.category, reason, id, seat)
			src.pos.After = append(src.pos.After[:0], key...)
			n++
		}
		if err = rows.Err(); err != nil {
			return false, err
		}
		*src.count += int64(n)
		src.pos.Done = n < limit
		complete = complete && src.pos.Done
	}
	if complete {
		for _, seat := range booking.VenueSeats() {
			if s.MissingSeats[seat] {
				s.note(inventory, "missing_venue_seat", "", seat)
			}
		}
		if err := tx.QueryRowContext(ctx, "SELECT UTC_TIMESTAMP(6)").Scan(&s.CompletedAt); err != nil {
			return false, err
		}
	}
	return complete, nil
}

// Full holds one read-only repeatable snapshot and requires even the most
// recent delivery to have finished. Stop writes and drain Kafka first.
func Full(ctx context.Context, db *sql.DB) (Report, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return Report{}, err
	}
	defer tx.Rollback()
	var utc, local time.Time
	if err = tx.QueryRowContext(ctx, "SELECT UTC_TIMESTAMP(6),CURRENT_TIMESTAMP(6)").Scan(&utc, &local); err != nil {
		return Report{}, err
	}
	var s sweep
	for {
		complete, err := s.page(ctx, tx, utc, local, 0, 1024)
		if err != nil {
			return Report{}, err
		}
		if complete {
			return s.Report, tx.Commit()
		}
	}
}
