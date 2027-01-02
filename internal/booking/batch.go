package booking

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"ticketing/internal/events"
	"ticketing/internal/telemetry"
)

const maxClaims = 96

type claimRequest struct {
	id, owner, seat, request string
	ctx                      context.Context
}

type claimGroup struct {
	items  []claimRequest
	done   chan struct{}
	orders map[string]Order
	err    error
}

type batcher struct {
	sync.Mutex
	group *claimGroup
}

// Reserve on the original request context when batching is off. Otherwise
// each caller retains its own Redis guard until the shared commit has finished.
func (s *Store) reserveClaim(ctx context.Context, id, owner, seat, request string) (Order, error) {
	single := func() (Order, error) { return s.claim(ctx, id, owner, seat, request) }
	if s.BatchWindow <= 0 {
		return retryDeadlock(ctx, single)
	}
	s.batches.Lock()
	g := s.batches.group
	if g == nil {
		g = &claimGroup{done: make(chan struct{})}
		s.batches.group = g
		time.AfterFunc(s.BatchWindow, func() {
			s.batches.Lock()
			if s.batches.group != g {
				s.batches.Unlock()
				return
			}
			s.batches.group = nil
			s.batches.Unlock()
			s.flushClaims(g)
		})
	}
	g.items = append(g.items, claimRequest{id, owner, seat, request, ctx})
	full := len(g.items) == maxClaims
	if full {
		s.batches.group = nil
	}
	s.batches.Unlock()
	if full {
		s.flushClaims(g)
	}
	<-g.done
	// Only collisions before commit can split the group. An ambiguous commit
	// result must go back to the client for reconciliation with its original key.
	var dup *mysql.MySQLError
	if errors.Is(g.err, ErrConflict) || (errors.As(g.err, &dup) && dup.Number == 1062) {
		return retryDeadlock(ctx, single)
	}
	if g.err != nil {
		return Order{}, g.err
	}
	if o, ok := g.orders[id]; ok {
		return o, nil
	}
	return Order{}, ctx.Err()
}

func (s *Store) flushClaims(g *claimGroup) {
	defer close(g.done)
	// A disconnected buyer must not cancel another buyer's transaction.
	items := g.items[:0]
	for _, v := range g.items {
		if v.ctx.Err() == nil {
			items = append(items, v)
		}
	}
	if len(items) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	g.orders, g.err = retryDeadlock(ctx, func() (map[string]Order, error) { return s.claimMany(ctx, items) })
}

// Each insert must claim a distinct, available seat. A partial match rolls
// back all changes before individual requests can retry in isolation.
func (s *Store) claimMany(ctx context.Context, items []claimRequest) (map[string]Order, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	parents := make(map[string]string)
	ids := make([]any, 0, len(items))
	values := make([]any, 0, len(items)*6)
	for _, v := range items {
		values = append(values, v.id, v.owner, v.request, v.seat, Price, s.HoldTTL.Microseconds())
		ids = append(ids, v.id)
		if p := telemetry.Parent(v.ctx); p != "" {
			parents[v.id] = p
		}
	}
	const tuple = "(?,?,?,?,'held',?,1,TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),UTC_TIMESTAMP(6)),"
	_, err = tx.ExecContext(ctx, `INSERT INTO orders(id,owner,request_id,seat_id,status,price,version,expires_at,created_at) VALUES `+
		strings.TrimSuffix(strings.Repeat(tuple, len(items)), ","), values...)
	if err != nil {
		return nil, err
	}
	in := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	res, err := tx.ExecContext(ctx, `UPDATE orders o STRAIGHT_JOIN seats s ON s.id=o.seat_id
 SET s.order_id=o.id WHERE o.id IN (`+in+`) AND s.order_id IS NULL`, ids...)
	if err != nil {
		return nil, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	if int(n) != len(items) {
		return nil, ErrConflict
	}
	rows, err := tx.QueryContext(ctx, "SELECT "+fields+",FALSE FROM orders o WHERE o.id IN ("+in+")", ids...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	results := make(map[string]Order, len(ids))
	batch := make([]events.Event, 0, len(ids))
	for rows.Next() {
		o, err := scan(rows)
		if err != nil {
			return nil, err
		}
		results[o.ID] = o
		e := o.event()
		e.Traceparent = parents[o.ID]
		batch = append(batch, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(results) != len(ids) {
		return nil, fmt.Errorf("expected %d holds, found %d", len(ids), len(results))
	}
	if err := events.AppendBatch(ctx, tx, batch); err != nil {
		return nil, err
	}
	return results, tx.Commit()
}
