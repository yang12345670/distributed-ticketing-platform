package main

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"ticketing/internal/roomload"
)

// The soak uses only HTTP to create holds. After the one-time seat seed,
// the observer never writes to MySQL. Only the real expiry workers free seats.
type soakReport struct {
	StartedUTC                                                               time.Time
	Population, MaxActive, Inventory, Rate, MinimumRPS, Seconds, HoldSeconds int
	Attempts, Created, Errors                                                int
	ElapsedSeconds, CreatedRPS, P50ms, P95ms, P99ms, ScheduledP99ms          float64
	HTTPStatuses                                                             map[int]int
	SecondsCompleted                                                         []int
	Windows                                                                  []soakWindow
	Room                                                                     roomload.Report
	Audit                                                                    soakAudit
	Valid, MeetsTarget                                                       bool
}

type soakWindow struct {
	StartSecond, Seconds, Successes, Completions, Errors int
	CompletedRPS, P95ms, P99ms, ScheduledP99ms           float64
}

type soakAudit struct {
	Orders, Expired, Seats, Occupied, Payments, Events, Receipts, Projections int
	Mismatches, Pending, Active                                               int
	DrainSeconds                                                              float64
}

func (a soakAudit) good(n, seats int) bool {
	return a.Orders == n && a.Expired == n && a.Seats == seats+96 && a.Occupied == 0 && a.Payments == 0 && a.Events == 2*n && a.Receipts == a.Events && a.Projections == n && a.Mismatches == 0 && a.Pending == 0 && a.Active == 0
}

func (r *soakReport) assess() {
	r.Valid = r.Attempts == r.Rate*r.Seconds && r.Created == r.Attempts && r.Errors == 0 && r.Room.Pass && len(r.Room.Samples) >= r.Seconds+5 && r.ElapsedSeconds <= float64(r.Seconds+4) && r.Audit.good(r.Created, r.Inventory)
	r.MeetsTarget = r.Valid && len(r.Windows) > 0 && r.CreatedRPS >= float64(r.MinimumRPS) && r.P99ms < 100 && r.ScheduledP99ms < 100
	for _, w := range r.Windows {
		if w.CompletedRPS < float64(r.MinimumRPS) || w.P99ms >= 100 || w.ScheduledP99ms >= 100 {
			r.MeetsTarget = false
		}
	}
}

type outcome struct {
	seq, code          int
	id                 [16]byte
	elapsed, scheduled time.Duration
	end                time.Time
}

func sendSoak(base, token string, due time.Time, i, inventory int, hold time.Duration) outcome {
	seat := seatID(i%inventory, false)
	body := []byte(`{"seatId":"` + seat + `"}`)
	var o struct {
		ID, SeatID, Status   string
		Price                int
		CreatedAt, ExpiresAt time.Time
	}
	key := strconv.Itoa(i + 1)
	time.Sleep(time.Until(due))
	start := time.Now()
	code := request("POST", base+"/api/orders", token, key, body, &o)
	end := time.Now()
	v := outcome{seq: i, code: code, elapsed: end.Sub(start), scheduled: end.Sub(due), end: end}
	if code == 200 {
		if len(o.ID) != 32 || o.Status != "held" || o.SeatID != seat || o.Price != 380 || o.ExpiresAt.Sub(o.CreatedAt) != hold {
			v.code = 0
		} else if _, err := hex.Decode(v.id[:], []byte(o.ID)); err != nil {
			v.code = 0
		}
	}
	return v
}

// The fields in each bucket refer to the scheduled requests in that window,
// except Completions and CompletedRPS which use actual response timestamps.
func window(r *soakReport, begin, end int, lat, scheduled []int32, success int) soakWindow {
	var completed int
	for _, n := range r.SecondsCompleted[begin:end] {
		completed += n
	}
	return soakWindow{begin, end - begin, success, completed, len(lat) - success, float64(completed) / float64(end-begin), pctl(lat, 95), pctl(lat, 99), pctl(scheduled, 99)}
}

func pctl(xs []int32, p int) float64 {
	if len(xs) == 0 {
		return 0
	}
	slices.Sort(xs)
	return float64(xs[(len(xs)*p-1)/100]) / 1000
}

func issue(r *soakReport, base string, tokens []string, hold time.Duration) [][16]byte {
	rate, n := r.Rate, r.Seconds*r.Rate
	ids := make([][16]byte, n)
	lat, sched := make([]int32, n), make([]int32, n)
	r.HTTPStatuses = map[int]int{}
	r.SecondsCompleted = make([]int, r.Seconds)
	start := time.Now().Add(time.Second)
	r.StartedUTC = start.UTC()
	results := make(chan outcome, 2048)
	// A bounded open-loop scheduler retains the intended time even under
	// backpressure. All latency caused by late dispatch is reported separately.
	permits := make(chan struct{}, 1536)
	go func() {
		for i := range n {
			due := start.Add(offset(i, rate))
			time.Sleep(time.Until(due.Add(-10 * time.Millisecond)))
			permits <- struct{}{}
			go func() { results <- sendSoak(base, tokens[i%len(tokens)], due, i, r.Inventory, hold); <-permits }()
		}
	}()
	var latest time.Time
	const span = 60
	counts := make([]int, (r.Seconds+span-1)/span)
	successes := make([]int, len(counts))
	next := 0
	for range n {
		x := <-results
		i := x.seq
		r.Attempts++
		r.HTTPStatuses[x.code]++
		if x.end.After(latest) {
			latest = x.end
		}
		lat[i] = int32(min(x.elapsed.Microseconds(), 1<<31-1))
		sched[i] = int32(min(x.scheduled.Microseconds(), 1<<31-1))
		k := i / (span * rate)
		counts[k]++
		if x.code == 200 {
			ids[i] = x.id
			r.Created++
			successes[k]++
			if t := int(x.end.Sub(start) / time.Second); t >= 0 && t < r.Seconds {
				r.SecondsCompleted[t]++
			}
		} else {
			r.Errors++
			if r.Errors <= 3 {
				log.Printf("request %d failed with status %d", i, x.code)
			}
		}
		for next < len(counts) && counts[next] == min(span, r.Seconds-next*span)*rate {
			a, b := next*span, min((next+1)*span, r.Seconds)
			w := window(r, a, b, lat[a*rate:b*rate], sched[a*rate:b*rate], successes[next])
			r.Windows = append(r.Windows, w)
			log.Printf("seconds %d-%d completed %.2f/s P95 %.3f ms P99 %.3f ms scheduled P99 %.3f ms errors %d", a, b, w.CompletedRPS, w.P95ms, w.P99ms, w.ScheduledP99ms, w.Errors)
			next++
		}
	}
	r.ElapsedSeconds = latest.Sub(start).Seconds()
	r.CreatedRPS = float64(r.Created) / r.ElapsedSeconds
	// Complete the wall-clock buckets before computing the final pass/fail.
	for i, w := range r.Windows {
		total := 0
		for _, v := range r.SecondsCompleted[w.StartSecond : w.StartSecond+w.Seconds] {
			total += v
		}
		r.Windows[i].Completions = total
		r.Windows[i].CompletedRPS = float64(total) / float64(w.Seconds)
	}
	r.P50ms = pctl(lat, 50)
	r.P95ms = pctl(lat, 95)
	r.P99ms = pctl(lat, 99)
	r.ScheduledP99ms = pctl(sched, 99)
	return ids
}

func soak(port, population, active, seats int, hold, drain, ramp time.Duration, opts result) error {
	if opts.TargetRPS < 1 || opts.TargetRPS > 20000 || opts.Seconds < 10 || opts.Seconds > 3600 || opts.MinimumRPS < 1 ||
		population <= active || active < 1 || seats < 1 || seats > maxSeats || hold < time.Second || hold%time.Second != 0 ||
		time.Duration(min(seats, active))*time.Second/time.Duration(opts.TargetRPS) <= hold+time.Second ||
		ramp < 0 || drain < hold || port < 1 || port > 65535 {
		return errors.New("soak requires an isolated population larger than the active cap, enough seats and buyers to outlast each hold, and time for expiry")
	}
	cfg, err := mysql.ParseDSN(os.Getenv("MYSQL_DSN"))
	if err != nil {
		return err
	}
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil || host != "127.0.0.1" || cfg.Net != "tcp" || !strings.HasSuffix(cfg.DBName, "_load") {
		return errors.New("use a dedicated loopback *_load MySQL database")
	}
	cfg.ParseTime = true
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return err
	}
	defer db.Close()
	if count(db, "orders") != 0 || count(db, "seats") != 96 || count(db, "outbox") != 0 {
		return errors.New("expected a fresh isolated stack")
	}
	seed(db, seats)
	r := soakReport{Population: population, MaxActive: active, Inventory: seats, Rate: opts.TargetRPS, MinimumRPS: opts.MinimumRPS, Seconds: opts.Seconds, HoldSeconds: int(hold / time.Second)}
	api := fmt.Sprintf("127.0.0.1:%d", port)
	ready := make(chan []string)
	room := make(chan roomload.Report, 1)
	go func() {
		room <- roomload.Run(roomload.Config{API: api, Redis: os.Getenv("REDIS_ADDR"), Users: population, Workers: 128, MaxActive: active, Ramp: ramp, Hold: time.Duration(opts.Seconds+5) * time.Second}, ready)
	}()
	tokens := <-ready
	if len(tokens) < active {
		return fmt.Errorf("only %d users admitted, expected %d", len(tokens), active)
	}
	ids := issue(&r, "http://"+api, tokens, hold)
	r.Room = <-room
	if err := auditSoak(db, &r, tokens, ids, drain); err != nil {
		return err
	}
	r.assess()
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		return err
	}
	if !r.MeetsTarget {
		return errors.New("soak failed a correctness, throughput or latency check")
	}
	return nil
}

// Read two ordered streams of event keys. The inbox primary and outbox
// unique index allow a covering scan without one lookup per order.
func auditSoak(db *sql.DB, r *soakReport, tokens []string, ids [][16]byte, drain time.Duration) error {
	a := &r.Audit
	done := r.StartedUTC.Add(time.Duration(r.ElapsedSeconds * 1e9))
	for {
		a.Active = count(db, "orders WHERE status='held'")
		a.Pending = count(db, "outbox WHERE next_attempt IS NOT NULL")
		a.DrainSeconds = time.Since(done).Seconds()
		if (a.Active == 0 && a.Pending == 0) || a.DrainSeconds >= drain.Seconds() {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	log.Printf("final hold and event check in %.3f s, verifying %d receipts", a.DrainSeconds, len(ids))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	a.Seats = count(db, "seats")
	a.Occupied = count(db, "seats WHERE order_id IS NOT NULL")
	a.Payments = count(db, "payments")
	// One read-only snapshot per ordered stream. The server has drained
	// before this step. Any remaining writes already fail the audit above.
	type stream struct {
		query string
		rows  *sql.Rows
	}
	ss := []stream{
		{"SELECT id,owner,request_id,seat_id,status,version,price FROM orders ORDER BY id", nil},
		{"SELECT order_id,owner,seat_id,status,version,price FROM order_projection ORDER BY order_id", nil},
		{"SELECT order_id,version FROM outbox FORCE INDEX(event_key) ORDER BY order_id,version", nil},
		{"SELECT order_id,version FROM inbox ORDER BY order_id,version", nil},
	}
	for i := range ss {
		rows, err := db.QueryContext(ctx, ss[i].query)
		if err != nil {
			return err
		}
		ss[i].rows = rows
		defer rows.Close()
	}
	orders, projections := ss[0].rows, ss[1].rows
	var id, owner, key, seat, state, pID, pOwner, pSeat, pState, eID string
	var version, price, pVersion, pPrice, eVersion int
	for orders.Next() {
		if err := orders.Scan(&id, &owner, &key, &seat, &state, &version, &price); err != nil {
			return err
		}
		a.Orders++
		if state == "expired" {
			a.Expired++
		}
		index, err := strconv.Atoi(key)
		var value [16]byte
		if err != nil || index < 1 || index > len(ids) || len(id) != 32 {
			return errors.New("unknown order key or ID")
		}
		if _, err := hex.Decode(value[:], []byte(id)); err != nil {
			return err
		}
		i := index - 1
		if value != ids[i] || seat != seatID(i%r.Inventory, false) || owner != tokens[i%len(tokens)][:64] || state != "expired" || version != 2 || price != 380 {
			a.Mismatches++
		}
		ids[i] = [16]byte{}
		if !projections.Next() {
			return errors.New("missing order projection")
		}
		if err := projections.Scan(&pID, &pOwner, &pSeat, &pState, &pVersion, &pPrice); err != nil {
			return err
		}
		a.Projections++
		if pID != id || pOwner != owner || pSeat != seat || pState != state || pVersion != version || pPrice != price {
			a.Mismatches++
		}
		for j := 2; j < 4; j++ {
			for v := 1; v <= 2; v++ {
				if !ss[j].rows.Next() {
					return fmt.Errorf("missing event or receipt for order %d", a.Orders)
				}
				if err := ss[j].rows.Scan(&eID, &eVersion); err != nil {
					return err
				}
				if eID != id || eVersion != v {
					a.Mismatches++
				}
				if j == 2 {
					a.Events++
				} else {
					a.Receipts++
				}
			}
		}
		if a.Orders%1000000 == 0 {
			log.Printf("audited %d orders", a.Orders)
		}
	}
	for _, s := range ss {
		if s.rows.Next() {
			return errors.New("extra projection, event or receipt")
		}
		if err := s.rows.Err(); err != nil {
			return err
		}
	}
	return nil
}
