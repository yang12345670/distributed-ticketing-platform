// Command resload sends scheduled HTTP reservations to an isolated local stack.
// Use one empty disposable *_load database per run. The app must be connected
// to that database. Nothing is truncated, reconfigured or deleted.
package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"ticketing/internal/roomload"
)

const maxSeats = 26 * 26 * 26 * 9

var client = &http.Client{
	Transport:     &http.Transport{MaxIdleConns: 512, MaxIdleConnsPerHost: 512, MaxConnsPerHost: 512},
	Timeout:       8 * time.Second,
	CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
}

type sample struct {
	seat, order, owner      string
	status                  int
	paid                    bool
	elapsed, scheduled, lag time.Duration
}

type result struct {
	Room                                     *roomload.Report `json:",omitempty"`
	Mode                                     string
	Paid                                     int `json:",omitempty"`
	TargetRPS, MinimumRPS, Seconds, Attempts int
	Admitted, Created, Conflicts, Errors     int
	ElapsedSeconds, CompletedRPS, CreatedRPS float64
	P50ms, P95ms, P99ms, SuccessP95ms        float64
	ScheduleP95ms, StartLagP95ms             float64
	CompletedPerSecond                       []int
	HTTPStatuses                             map[int]int
	Orders, SeatsClaimed, DuplicateClaims    int
	MissingOrMismatched, Outbox              int
	PendingAtEnd, PendingAfterDrain          int
	DrainSeconds                             float64
	Valid, MeetsTarget                       bool
}

func seatID(i int, hot bool) string {
	if hot {
		return fmt.Sprintf("%c%d", 'A'+(i%96)/12, i%12+1)
	}
	// Three-letter rows allow 158,184 distinct seats within VARCHAR(4).
	row := i / 9
	return fmt.Sprintf("%c%c%c%d", 'A'+row/676, 'A'+(row/26)%26, 'A'+row%26, i%9+1)
}

func seed(db *sql.DB, n int) {
	for i := 0; i < n; {
		var args []any
		for i < n && len(args) < 1000 {
			args = append(args, seatID(i, false))
			i++
		}
		_, err := db.Exec("INSERT INTO seats(id) VALUES "+strings.TrimSuffix(strings.Repeat("(?),", len(args)), ","), args...)
		must(err)
	}
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
func count(db *sql.DB, query string) int {
	var n int
	must(db.QueryRow("SELECT COUNT(*) FROM " + query).Scan(&n))
	return n
}

func request(method, url, token, key string, body []byte, out any) int {
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	must(err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0
	}
	if resp.StatusCode == 200 && json.Unmarshal(data, out) != nil {
		return 0
	}
	return resp.StatusCode
}

func exercise(url string, s *sample, due time.Time, token string, pay bool) {
	var session struct{ Token string }
	var queue struct{ Admitted bool }
	var order struct{ ID, Status, SeatID string }
	if token == "" {
		if request("POST", url+"/api/session", "", "", nil, &session) != 200 || len(session.Token) < 64 {
			return
		}
		if request("GET", url+"/api/queue", session.Token, "", nil, &queue) != 200 || !queue.Admitted {
			return
		}
		token = session.Token
	}
	s.owner = token[:64]
	body := []byte(fmt.Sprintf(`{"seatId":"%s"}`, s.seat))
	time.Sleep(time.Until(due))
	before := time.Now()
	s.status = request("POST", url+"/api/orders", token, s.owner, body, &order)
	end := time.Now()
	s.elapsed = end.Sub(before)
	s.scheduled = end.Sub(due)
	s.lag = before.Sub(due)
	if s.status == 200 {
		if order.ID == "" || order.SeatID != s.seat || order.Status != "held" {
			s.status = 0
			return
		}
		s.order = order.ID
		if pay {
			var receipt struct{ ID, Status, SeatID string }
			s.paid = request("POST", url+"/api/orders/"+s.order+"/pay", token, "", nil, &receipt) == 200 &&
				receipt.Status == "paid" && receipt.ID == s.order && receipt.SeatID == s.seat
		}
	}
}

func percentile(xs []time.Duration, p int) float64 {
	if len(xs) == 0 {
		return 0
	}
	sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
	return float64(xs[(len(xs)*p+99)/100-1].Microseconds()) / 1000
}

func summarize(samples []sample, start, end time.Time, r *result) {
	var durations, success, scheduled, lag []time.Duration
	r.CompletedPerSecond = make([]int, r.Seconds)
	r.HTTPStatuses = make(map[int]int)
	for i, s := range samples {
		r.HTTPStatuses[s.status]++
		if s.owner != "" {
			r.Admitted++
			durations = append(durations, s.elapsed)
			scheduled = append(scheduled, s.scheduled)
			lag = append(lag, s.lag)
		}
		switch s.status {
		case 200:
			r.Created++
			if s.paid {
				r.Paid++
			}
			success = append(success, s.elapsed)
		case 409:
			r.Conflicts++
		default:
			r.Errors++
			continue
		}
		idx := int((r.due(i) + s.scheduled) / time.Second)
		if idx >= 0 && idx < len(r.CompletedPerSecond) {
			r.CompletedPerSecond[idx]++
		}
	}
	r.ElapsedSeconds = end.Sub(start).Seconds()
	r.CompletedRPS = float64(r.Created+r.Conflicts) / r.ElapsedSeconds
	r.CreatedRPS = float64(r.Created) / r.ElapsedSeconds
	r.P50ms = percentile(durations, 50)
	r.P95ms = percentile(durations, 95)
	r.P99ms = percentile(durations, 99)
	r.SuccessP95ms = percentile(success, 95)
	r.ScheduleP95ms = percentile(scheduled, 95)
	r.StartLagP95ms = percentile(lag, 95)
}

func audit(db *sql.DB, samples []sample, r *result, end time.Time, drain time.Duration) {
	pending := func() int { return count(db, "outbox WHERE next_attempt IS NOT NULL") }
	r.PendingAtEnd = pending()
	r.PendingAfterDrain = r.PendingAtEnd
	for time.Since(end) < drain && r.PendingAfterDrain > 0 {
		time.Sleep(250 * time.Millisecond)
		r.PendingAfterDrain = pending()
	}
	r.DrainSeconds = time.Since(end).Seconds()
	expected := map[string]sample{}
	for _, s := range samples {
		if s.status == 200 {
			expected[s.order] = s
		}
	}
	rows, err := db.Query(`SELECT o.id,o.seat_id,o.owner,o.status,COALESCE(s.order_id,'')
 FROM orders o LEFT JOIN seats s ON s.id=o.seat_id`)
	must(err)
	defer rows.Close()
	wantState := "held"
	if r.Mode == "race" {
		wantState = "paid"
	}
	seen := map[string]bool{}
	for rows.Next() {
		var id, seat, owner, state, claim string
		must(rows.Scan(&id, &seat, &owner, &state, &claim))
		r.Orders++
		if seen[seat] {
			r.DuplicateClaims++
		}
		seen[seat] = true
		if s, ok := expected[id]; !ok || s.seat != seat || s.owner != owner || state != wantState || claim != id {
			r.MissingOrMismatched++
		}
		delete(expected, id)
	}
	must(rows.Err())
	r.MissingOrMismatched += len(expected)
	r.SeatsClaimed = count(db, "seats WHERE order_id IS NOT NULL")
	r.Outbox = count(db, "outbox")
	if r.PendingAfterDrain == 0 {
		r.MissingOrMismatched += count(db, `orders o LEFT JOIN order_projection p ON p.order_id=o.id
   LEFT JOIN inbox i ON i.order_id=o.id AND i.version=o.version
   WHERE p.order_id IS NULL OR i.order_id IS NULL OR p.status<>o.status OR p.seat_id<>o.seat_id OR p.owner<>o.owner OR p.version<>o.version`)
	}
	expectedCount := r.Attempts
	if r.Mode == "hot" {
		expectedCount = min(96, r.Attempts)
	} else if r.Mode == "race" {
		expectedCount = min(96, (r.Attempts+63)/64)
		if r.Paid != expectedCount {
			r.MissingOrMismatched++
		}
	}
	r.Valid = r.Created == expectedCount && r.Orders == r.Created &&
		r.SeatsClaimed == r.Created && r.Outbox == r.Created+r.Paid &&
		r.MissingOrMismatched == 0 && r.DuplicateClaims == 0 &&
		r.Errors == 0 && r.PendingAfterDrain == 0
	r.MeetsTarget = r.atTarget()
}

func (r result) atTarget() bool {
	return r.Valid && r.CompletedRPS >= float64(r.MinimumRPS) && r.P95ms < 100 && r.ScheduleP95ms < 100 &&
		(r.Mode != "fresh" || r.CreatedRPS >= float64(r.MinimumRPS))
}
func offset(i, rate int) time.Duration { return time.Duration(i) * time.Second / time.Duration(rate) }

// In race mode every group of 64 buyers targets one seat at the same
// scheduled instant. Only the winner can proceed to simulated payment.
func (r result) due(i int) time.Duration {
	if r.Mode == "race" {
		i = i / 64 * 64
	}
	return offset(i, r.TargetRPS)
}

func main() {
	var r result
	flag.StringVar(&r.Mode, "mode", "fresh", "fresh inventory, hot (96 seats), race (64 buyers per burst, winners pay), or soak (rotating seats)")
	flag.IntVar(&r.TargetRPS, "rate", 2100, "scheduled posts per second")
	flag.IntVar(&r.MinimumRPS, "min-rps", 2000, "required completed rate (new holds in fresh mode)")
	flag.IntVar(&r.Seconds, "seconds", 30, "offered load duration")
	port := flag.Int("port", 18190, "loopback HTTP port")
	drain := flag.Duration("drain", 30*time.Second, "maximum time to wait for projection")
	population := flag.Int("population", 0, "optional simultaneous polling population, including buyers")
	maxActive := flag.Int("max-active", 65000, "server cap for combined test")
	inventory := flag.Int("inventory", 124800, "soak seats to cycle through after holds expire")
	hold := flag.Duration("hold", 8*time.Second, "expected server hold duration in soak mode")
	ramp := flag.Duration("ramp", 30*time.Second, "queue entry ramp in soak mode")
	flag.Parse()
	if r.Mode == "soak" {
		if err := soak(*port, *population, *maxActive, *inventory, *hold, *drain, *ramp, r); err != nil {
			log.Fatal(err)
		}
		return
	}
	if *population != 0 && (*population <= *maxActive || *maxActive < r.Seconds*r.TargetRPS) {
		log.Fatal("combined mode needs users > admission cap >= attempts")
	}
	if r.MinimumRPS < 1 || r.TargetRPS < 1 || r.TargetRPS > 20000 || r.Seconds < 1 || r.Seconds > 180 || r.Mode != "hot" && r.Mode != "fresh" && r.Mode != "race" {
		log.Fatal("invalid workload")
	}
	r.Attempts = r.TargetRPS * r.Seconds
	if r.Mode == "fresh" && r.Attempts > maxSeats {
		log.Fatal("insufficient distinct seat IDs")
	}
	cfg, err := mysql.ParseDSN(os.Getenv("MYSQL_DSN"))
	must(err)
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil || host != "127.0.0.1" || !strings.HasSuffix(cfg.DBName, "_load") {
		log.Fatal("use a dedicated loopback *_load MySQL database")
	}
	db, err := sql.Open("mysql", cfg.FormatDSN())
	must(err)
	defer db.Close()
	if count(db, "orders") != 0 || count(db, "seats") != 96 {
		log.Fatal("expected newly initialized database")
	}
	if r.Mode == "fresh" {
		seed(db, r.Attempts)
	}
	url := fmt.Sprintf("http://127.0.0.1:%d", *port)
	var tokens []string
	var room chan roomload.Report
	if *population > 0 {
		ready := make(chan []string)
		room = make(chan roomload.Report, 1)
		cfg := roomload.Config{
			API: strings.TrimPrefix(url, "http://"), Redis: os.Getenv("REDIS_ADDR"),
			Users: *population, Workers: 128, MaxActive: *maxActive,
			Ramp: 20 * time.Second, Hold: time.Duration(r.Seconds+5) * time.Second,
		}
		go func() { room <- roomload.Run(cfg, ready) }()
		tokens = <-ready
		if len(tokens) < r.Attempts {
			log.Fatalf("only %d admitted, need %d", len(tokens), r.Attempts)
		}
	}
	samples := make([]sample, r.Attempts)
	var wg sync.WaitGroup
	start := time.Now().Add(time.Second)
	for i := range samples {
		due := start.Add(r.due(i))
		time.Sleep(time.Until(due.Add(-time.Second)))
		if r.Mode == "race" {
			samples[i].seat = seatID(i/64, true)
		} else {
			samples[i].seat = seatID(i, r.Mode == "hot")
		}
		var token string
		if tokens != nil {
			token = tokens[i]
		}
		wg.Go(func() { exercise(url, &samples[i], due, token, r.Mode == "race") })
	}
	wg.Wait()
	end := time.Now()
	summarize(samples, start, end, &r)
	audit(db, samples, &r, end, *drain)
	if room != nil {
		report := <-room
		r.Room = &report
		r.Valid = r.Valid && report.Pass && r.ElapsedSeconds < float64(r.Seconds+4)
		r.MeetsTarget = r.MeetsTarget && r.Valid
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	must(encoder.Encode(r))
	if !r.MeetsTarget {
		os.Exit(1)
	}
}
