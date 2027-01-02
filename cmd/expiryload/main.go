// Command expiryload abandons a wave of real HTTP reservations, measures how
// quickly their seats return to stock and reconciles MySQL and Kafka delivery.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"log"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

type result struct {
	StartedUTC              time.Time
	ReservationRun          json.RawMessage
	HoldSeconds, PollMS     float64
	FirstDueUTC, LastDueUTC time.Time

	Samples, PeakOverdue                                   int
	MaxObservedOverdueMS                                   float64
	FirstDeadlineToReleaseSeconds, LastDeadlineToReleaseMS float64
	ObservedReleasesPerSecond                              float64
	PendingAtRelease, PendingAfterDrain                    int
	FirstDeadlineToDeliverySeconds, DeadlineToInboxP95MS   float64

	Orders, Expired, Seats, SeatsClaimed, Events, Receipts, Projections int
	WrongOrders, MissingEvents, WrongReceipts, WrongProjections         int
	Valid                                                               bool
}

func (r *result) releaseObserved(now time.Time) {
	r.FirstDeadlineToReleaseSeconds = now.Sub(r.FirstDueUTC).Seconds()
	r.LastDeadlineToReleaseMS = now.Sub(r.LastDueUTC).Seconds() * 1000
	r.ObservedReleasesPerSecond = float64(r.Orders) / r.FirstDeadlineToReleaseSeconds
}

func (r *result) reconciled(target int) bool {
	return r.Orders == target && r.Expired == target && r.Seats == target+96 && r.SeatsClaimed == 0 &&
		r.Events == 2*target && r.Receipts == r.Events && r.Projections == target &&
		r.PendingAfterDrain == 0 && r.WrongOrders+r.MissingEvents+r.WrongReceipts+r.WrongProjections == 0
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

// Use the server clock for both the deadline and the observation. The final
// check also counts seat pointers so an empty due queue alone cannot pass.
func (r *result) observe(db *sql.DB, poll, timeout time.Duration) bool {
	var now time.Time
	must(db.QueryRow("SELECT UTC_TIMESTAMP(6)").Scan(&now))
	time.Sleep(r.FirstDueUTC.Sub(now) - poll)
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	for {
		var n int
		var oldestUS int64
		must(db.QueryRow(`SELECT UTC_TIMESTAMP(6), COUNT(*),
 COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(expires_at), UTC_TIMESTAMP(6)),0)
 FROM orders WHERE status='held' AND expires_at<=UTC_TIMESTAMP(6)`).Scan(&now, &n, &oldestUS))
		r.Samples++
		r.PeakOverdue = max(r.PeakOverdue, n)
		r.MaxObservedOverdueMS = max(r.MaxObservedOverdueMS, float64(oldestUS)/1000)
		if n == 0 && !now.Before(r.LastDueUTC) {
			must(db.QueryRow("SELECT UTC_TIMESTAMP(6),COUNT(*) FROM seats WHERE order_id IS NOT NULL").Scan(&now, &r.SeatsClaimed))
			if r.SeatsClaimed != 0 {
				return false
			}
			r.releaseObserved(now)
			return now.Sub(r.FirstDueUTC) <= timeout
		}
		if now.Sub(r.FirstDueUTC) > timeout {
			return false
		}
		<-ticker.C
	}
}

func (r *result) audit(db *sql.DB, target int, timeout time.Duration, released bool) {
	var now time.Time
	pending := func() int {
		var n int
		must(db.QueryRow("SELECT UTC_TIMESTAMP(6),COUNT(*) FROM outbox WHERE next_attempt IS NOT NULL").Scan(&now, &n))
		return n
	}
	r.PendingAtRelease = pending()
	r.PendingAfterDrain = r.PendingAtRelease
	for released && r.PendingAfterDrain > 0 && now.Sub(r.FirstDueUTC) < timeout {
		time.Sleep(100 * time.Millisecond)
		r.PendingAfterDrain = pending()
	}
	if released && r.PendingAfterDrain == 0 {
		r.FirstDeadlineToDeliverySeconds = now.Sub(r.FirstDueUTC).Seconds()
	}
	must(db.QueryRow(`SELECT
 (SELECT COUNT(*) FROM orders),
 (SELECT COUNT(*) FROM orders WHERE status='expired' AND version=2),
 (SELECT COUNT(*) FROM seats),
 (SELECT COUNT(*) FROM seats WHERE order_id IS NOT NULL),
 (SELECT COUNT(*) FROM outbox),
 (SELECT COUNT(*) FROM inbox),
 (SELECT COUNT(*) FROM order_projection)`).Scan(&r.Orders, &r.Expired, &r.Seats, &r.SeatsClaimed, &r.Events, &r.Receipts, &r.Projections))
	must(db.QueryRow(`SELECT COUNT(*) FROM orders o LEFT JOIN seats s ON s.id=o.seat_id
 WHERE o.status<>'expired' OR o.version<>2 OR s.id IS NULL OR s.order_id IS NOT NULL`).Scan(&r.WrongOrders))
	must(db.QueryRow(`SELECT COUNT(*) FROM orders o
 LEFT JOIN outbox a ON a.order_id=o.id AND a.version=1
 LEFT JOIN outbox b ON b.order_id=o.id AND b.version=2
 WHERE a.id IS NULL OR b.id IS NULL`).Scan(&r.MissingEvents))
	must(db.QueryRow(`SELECT COUNT(*) FROM outbox b
 LEFT JOIN inbox i ON i.order_id=b.order_id AND i.version=b.version
 WHERE i.order_id IS NULL OR b.published_at IS NULL OR b.next_attempt IS NOT NULL`).Scan(&r.WrongReceipts))
	must(db.QueryRow(`SELECT COUNT(*) FROM orders o LEFT JOIN order_projection p ON p.order_id=o.id
 WHERE p.order_id IS NULL OR p.status<>o.status OR p.version<>o.version OR p.seat_id<>o.seat_id
 OR p.owner<>o.owner OR p.price<>o.price OR p.expires_at<>o.expires_at OR p.created_at<>o.created_at`).Scan(&r.WrongProjections))
	r.Valid = released && now.Sub(r.FirstDueUTC) <= timeout && r.reconciled(target)
	if r.Valid {
		var us int64
		must(db.QueryRow(`SELECT TIMESTAMPDIFF(MICROSECOND,o.expires_at,i.processed_at) AS lag_us
 FROM orders o JOIN inbox i ON i.order_id=o.id AND i.version=2 ORDER BY lag_us LIMIT 1 OFFSET ?`, (target*95-1)/100).Scan(&us))
		r.DeadlineToInboxP95MS = float64(us) / 1000
	}
}

func main() {
	driver := flag.String("resload", "bin/resload", "path to the compiled reservation driver")
	port := flag.Int("port", 18190, "loopback HTTP port")
	rate := flag.Int("rate", 5200, "scheduled reservations per second")
	seconds := flag.Int("seconds", 3, "duration of the reservation wave")
	hold := flag.Duration("hold", 12*time.Second, "expected server hold duration")
	poll := flag.Duration("poll", 50*time.Millisecond, "interval between MySQL observations")
	timeout := flag.Duration("timeout", 210*time.Second, "release and event drain budget from first expiry")
	flag.Parse()
	if *rate < 1 || *rate > 20000 || *seconds < 1 || *seconds > 180 || *port < 1 || *port > 65535 ||
		*hold <= time.Duration(*seconds+2)*time.Second || *poll < 10*time.Millisecond || *timeout <= *poll {
		log.Fatal("invalid settings: allow time between the last reservation and the first expiry")
	}
	cfg, err := mysql.ParseDSN(os.Getenv("MYSQL_DSN"))
	must(err)
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil || cfg.Net != "tcp" || host != "127.0.0.1" || !strings.HasSuffix(cfg.DBName, "_load") {
		log.Fatal("use a dedicated loopback *_load MySQL database")
	}
	cfg.ParseTime = true
	cfg.Loc = time.UTC
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 3*time.Second, 10*time.Second, 10*time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	must(err)
	defer db.Close()
	r := result{StartedUTC: time.Now().UTC(), HoldSeconds: hold.Seconds(), PollMS: poll.Seconds() * 1000}
	ctx, cancel := context.WithTimeout(context.Background(), *hold+15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, *driver, "-mode", "fresh", "-rate", strconv.Itoa(*rate), "-seconds", strconv.Itoa(*seconds),
		"-port", strconv.Itoa(*port), "-drain", (*hold - time.Duration(*seconds+2)*time.Second).String())
	cmd.Stderr = os.Stderr
	raw, driverErr := cmd.Output()
	var setup struct {
		Valid   bool
		Created int
	}
	if json.Unmarshal(raw, &setup) != nil || !setup.Valid || setup.Created != (*rate)*(*seconds) {
		log.Fatalf("reservation setup failed (%v): %s", driverErr, raw)
	}
	// A slow but valid setup is still eligible to measure expiration.
	if driverErr != nil {
		log.Printf("reservation performance target missed: %v", driverErr)
	}
	r.ReservationRun = raw
	var mismatches int
	var now time.Time
	must(db.QueryRow(`SELECT UTC_TIMESTAMP(6),COUNT(*),MIN(expires_at),MAX(expires_at),
 SUM(TIMESTAMPDIFF(MICROSECOND,created_at,expires_at) <> ?) FROM orders WHERE status='held'`, hold.Microseconds()).
		Scan(&now, &r.Orders, &r.FirstDueUTC, &r.LastDueUTC, &mismatches))
	if !now.Before(r.FirstDueUTC) || r.Orders != setup.Created || mismatches != 0 {
		log.Fatal("incomplete or already expired initial inventory, check HOLD_SECONDS and test settings")
	}
	log.Printf("%d holds verified, first deadline %s", r.Orders, r.FirstDueUTC.Format(time.RFC3339Nano))
	released := r.observe(db, *poll, *timeout)
	r.audit(db, setup.Created, *timeout, released)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	must(enc.Encode(r))
	if !r.Valid {
		os.Exit(1)
	}
}
