// Package booking uses Redis to shed duplicate contenders, and InnoDB to
// arbitrate seat ownership even if Redis loses its state mid-request.
package booking

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	"ticketing/internal/events"
)

const Price = 380

var (
	ErrConflict = errors.New("This seat is taken or you already have a seat on hold. Refresh to check your order.")
	ErrState    = errors.New("This order has expired or changed. Refresh to see its current status.")
	ErrNotFound = errors.New("Order not found.")
	release     = redis.NewScript(`
 if redis.call('GET', KEYS[1]) == ARGV[1] then
   return redis.call('DEL', KEYS[1])
 end
 return 0`)
)

type Store struct {
	DB          *sql.DB
	Redis       *redis.Client
	HoldTTL     time.Duration
	BatchWindow time.Duration
	batches     batcher
}

type Seat struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

type Order struct {
	ID          string    `json:"id"`
	SeatID      string    `json:"seatId"`
	Status      string    `json:"status"`
	Price       int       `json:"price"`
	ExpiresAt   time.Time `json:"expiresAt"`
	CreatedAt   time.Time `json:"createdAt"`
	TicketReady bool      `json:"ticketReady"`
	Replayed    bool      `json:"-"`
	version     int
	owner       string
}

func (o Order) event() events.Event {
	return events.Event{OrderID: o.ID, Owner: o.owner, SeatID: o.SeatID, Status: o.Status, Price: o.Price, Version: o.version, ExpiresAt: o.ExpiresAt, CreatedAt: o.CreatedAt}
}

func (s *Store) Seats(ctx context.Context) ([]Seat, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT s.id,COALESCE(o.status,'available')
 FROM seats s LEFT JOIN orders o ON o.id=s.order_id
 ORDER BY LEFT(s.id,1),LENGTH(s.id),s.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	seats := make([]Seat, 0, 96)
	for rows.Next() {
		var seat Seat
		if err := rows.Scan(&seat.ID, &seat.Status); err != nil {
			return nil, err
		}
		if seat.Status == "paid" {
			seat.Status = "sold"
		}
		seats = append(seats, seat)
	}
	return seats, rows.Err()
}

const fields = "o.id,o.owner,o.seat_id,o.status,o.price,o.version,o.expires_at,o.created_at"
const orderQuery = `SELECT ` + fields + `, EXISTS(SELECT 1 FROM order_projection p
 WHERE p.order_id=o.id AND p.status='paid' AND p.version=o.version AND p.owner=o.owner AND p.seat_id=o.seat_id)
 FROM orders o`

type scanner interface{ Scan(...any) error }

func scan(row scanner) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.owner, &o.SeatID, &o.Status, &o.Price, &o.version, &o.ExpiresAt, &o.CreatedAt, &o.TicketReady)
	return o, err
}

func (s *Store) List(ctx context.Context, owner string) ([]Order, error) {
	rows, err := s.DB.QueryContext(ctx, orderQuery+" WHERE o.owner=? ORDER BY o.created_at DESC,o.id DESC", owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	orders := []Order{}
	for rows.Next() {
		o, err := scan(rows)
		if err != nil {
			return nil, err
		}
		orders = append(orders, o)
	}
	return orders, rows.Err()
}

func (s *Store) replay(ctx context.Context, owner, seat, request string) (Order, error) {
	o, err := scan(s.DB.QueryRowContext(ctx, orderQuery+" WHERE o.owner=? AND o.request_id=?", owner, request))
	if errors.Is(err, sql.ErrNoRows) || (err == nil && seat != o.SeatID) {
		return Order{}, ErrConflict
	}
	return o, err
}

// Keep concurrent inserts on nearby InnoDB pages as order history grows.
// The time prefix only affects locality. The database clock determines
// expiration and the signed session determines ownership.
func newOrderID(now time.Time) string {
	var id [16]byte
	binary.BigEndian.PutUint64(id[:8], uint64(now.UnixMilli())<<16)
	rand.Read(id[6:])
	return hex.EncodeToString(id[:])
}

func (s *Store) Reserve(ctx context.Context, owner, seat, request string) (Order, error) {
	id := newOrderID(time.Now())
	key := "ticket:seat:" + seat
	ok, err := s.Redis.SetNX(ctx, key, id, 5*time.Second).Result()
	if err != nil {
		return Order{}, err
	}
	if !ok {
		// A previous request may have committed just before releasing the guard.
		if request != "" {
			return s.replay(ctx, owner, seat, request)
		}
		return Order{}, ErrConflict
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		if err := release.Run(cleanup, s.Redis, []string{key}, id).Err(); err != nil {
			slog.Warn("seat guard will expire", "error", err)
		}
	}()
	// UNIQUE(owner,request_id) already serializes retries. Look up the
	// previous order only on a collision, keeping new holds to one transaction.
	if request == "" {
		request = id
	}
	o, err := s.reserveClaim(ctx, id, owner, seat, request)
	var duplicate *mysql.MySQLError
	if errors.As(err, &duplicate) && duplicate.Number == 1062 {
		return s.replay(ctx, owner, seat, request)
	}
	return o, err
}

func (s *Store) claim(ctx context.Context, id, owner, seat, request string) (Order, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return Order{}, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO orders(id,owner,request_id,seat_id,status,price,version,expires_at,created_at)
 VALUES(?,?,?,?,'held',?,1,TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),UTC_TIMESTAMP(6))`, id, owner, request, seat, Price, s.HoldTTL.Microseconds())
	if err != nil {
		return Order{}, err
	}
	res, err := tx.ExecContext(ctx, "UPDATE seats SET order_id=? WHERE id=? AND order_id IS NULL", id, seat)
	if err != nil {
		return Order{}, err
	}
	if n, err := res.RowsAffected(); err != nil {
		return Order{}, err
	} else if n != 1 {
		return Order{}, ErrConflict
	}
	o, err := scan(tx.QueryRowContext(ctx, "SELECT "+fields+",FALSE FROM orders o WHERE o.id=?", id))
	if err != nil {
		return Order{}, err
	}
	if err = events.Append(ctx, tx, o.event()); err != nil {
		return Order{}, err
	}
	return o, tx.Commit()
}

// Finish serializes payment, cancellation and expiry on the same order row.
// Database time is sampled after acquiring the lock, including any wait.
func (s *Store) Finish(ctx context.Context, owner, id, target string) (Order, error) {
	return retryDeadlock(ctx, func() (Order, error) { return s.finishOnce(ctx, owner, id, target) })
}

func (s *Store) finishOnce(ctx context.Context, owner, id, target string) (Order, error) {
	if target != "paid" && target != "cancelled" && target != "expired" {
		return Order{}, ErrState
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return Order{}, err
	}
	defer tx.Rollback()
	o, err := scan(tx.QueryRowContext(ctx, orderQuery+" WHERE o.id=? AND o.owner=? FOR UPDATE", id, owner))
	if errors.Is(err, sql.ErrNoRows) {
		return Order{}, ErrNotFound
	}
	if err != nil {
		return Order{}, err
	}
	if o.Status == target {
		o.Replayed = true
		return o, nil
	}
	if o.Status != "held" {
		return Order{}, ErrState
	}
	var due bool
	if err = tx.QueryRowContext(ctx, "SELECT expires_at<=UTC_TIMESTAMP(6) FROM orders WHERE id=?", id).Scan(&due); err != nil {
		return Order{}, err
	}
	if due {
		o.Status = "expired"
	} else if target == "expired" {
		return Order{}, ErrState
	} else {
		o.Status = target
	}
	o.version++
	if _, err = tx.ExecContext(ctx, "UPDATE orders SET status=?,version=? WHERE id=? AND status='held'", o.Status, o.version, id); err != nil {
		return Order{}, err
	}
	if o.Status == "paid" {
		// A simulated payment is a separate immutable record. Only capture
		// if the locked order still owns its seat. A failed outbox write
		// rolls back both the receipt and the paid transition.
		res, err := tx.ExecContext(ctx, `INSERT INTO payments (order_id,owner,amount,captured_at,source)
 SELECT ?,?,?,UTC_TIMESTAMP(6),'checkout' FROM seats WHERE id=? AND order_id=?`, id, owner, o.Price, o.SeatID, id)
		if err != nil {
			return Order{}, err
		}
		if n, err := res.RowsAffected(); err != nil {
			return Order{}, err
		} else if n != 1 {
			return Order{}, fmt.Errorf("seat mismatch for %s", id)
		}
	} else {
		res, err := tx.ExecContext(ctx, "UPDATE seats SET order_id=NULL WHERE id=? AND order_id=?", o.SeatID, id)
		if err != nil {
			return Order{}, err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return Order{}, fmt.Errorf("seat mismatch for %s", id)
		}
	}
	if err = events.Append(ctx, tx, o.event()); err != nil {
		return Order{}, err
	}
	if err = tx.Commit(); err != nil {
		return Order{}, err
	}
	if o.Status != target {
		return Order{}, ErrState
	}
	return o, nil
}
