package main

import (
	"context"
	"database/sql"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"ticketing/internal/queue"
)

type observedWriter struct {
	http.ResponseWriter
	status int
}

func (w *observedWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *observedWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

// Only registered routes become labels. A path containing an order ID or an
// unknown HTTP verb must never create an unbounded set of time series.
func instrument(next http.Handler, collectors ...prometheus.Collector) http.Handler {
	registry := prometheus.NewRegistry()
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ticketing_http_requests_total", Help: "API responses by route, method and status code.",
	}, []string{"route", "method", "code"})
	latency := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "ticketing_reservation_duration_seconds", Help: "Successful POST /api/orders request duration inside the Go server.",
		Buckets: []float64{.0005, .001, .002, .005, .01, .015, .02, .025, .03, .04, .05, .075, .1, .15, .25, .5, 1, 2, 5, 10},
	})
	for _, status := range []string{"200", "403", "409", "503"} {
		requests.WithLabelValues("/api/orders", "POST", status).Add(0)
	}
	registry.MustRegister(requests, latency)
	for _, c := range collectors {
		registry.MustRegister(c)
	}
	metrics := promhttp.HandlerFor(registry, promhttp.HandlerOpts{MaxRequestsInFlight: 2})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" && r.Method == http.MethodGet {
			metrics.ServeHTTP(w, r)
			return
		}
		if !strings.HasPrefix(r.URL.Path, "/api/") {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		ow := &observedWriter{ResponseWriter: w}
		next.ServeHTTP(ow, r)
		if ow.status == 0 {
			ow.status = http.StatusOK
			if r.Context().Err() != nil {
				// Label a disconnect before any response in metrics only.
				ow.status = 499
			}
		}
		method, route, ok := strings.Cut(r.Pattern, " ")
		if !ok {
			method, route = "other", "unmatched"
		}
		requests.WithLabelValues(route, method, strconv.Itoa(ow.status)).Inc()
		if r.Pattern == "POST /api/orders" && ow.status == http.StatusOK {
			latency.Observe(time.Since(start).Seconds())
		}
	})
}

// Redis and MySQL values are shared by all replicas. Use the maximum
// across replicas in the dashboard. Omit unavailable values instead of reporting
// a false zero. Pool counters, request counts and histograms are per process.
type stateCollector struct {
	db   *sql.DB
	room *queue.Queue
}

func metric(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc("ticketing_"+name, help, labels, nil)
}

var (
	queueWaiting  = metric("queue_waiting", "Live sessions waiting for admission.")
	queueActive   = metric("queue_active", "Live admission leases.")
	overdue       = metric("holds_overdue", "Holds past their database deadline.")
	oldestDue     = metric("holds_oldest_overdue_seconds", "Age of the oldest unreleased overdue hold.")
	pending       = metric("outbox_pending", "Events awaiting consumer acknowledgement.")
	oldestPending = metric("outbox_oldest_pending_seconds", "Age of the oldest unprocessed outbox entry.")
	pool          = metric("db_connections", "MySQL connection pool size by state.", "state")
	waits         = metric("db_wait_total", "Times a query waited for a MySQL pool connection.")
	waitSeconds   = metric("db_wait_seconds_total", "Total time waiting for a MySQL pool connection.")
	collectorOK   = metric("collector_success", "Whether the latest metrics query succeeded.", "source")
)

func (c stateCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{queueWaiting, queueActive, overdue, oldestDue, pending, oldestPending, pool, waits, waitSeconds, collectorOK} {
		ch <- d
	}
}
func (c stateCollector) Collect(ch chan<- prometheus.Metric) {
	gauge := func(d *prometheus.Desc, n float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, n, labels...)
	}
	ok := func(source string, err error) bool {
		if err != nil {
			gauge(collectorOK, 0, source)
			return false
		}
		gauge(collectorOK, 1, source)
		return true
	}
	stats := c.db.Stats()
	gauge(pool, float64(stats.InUse), "in_use")
	gauge(pool, float64(stats.Idle), "idle")
	gauge(pool, float64(stats.MaxOpenConnections), "max")
	ch <- prometheus.MustNewConstMetric(waits, prometheus.CounterValue, float64(stats.WaitCount))
	ch <- prometheus.MustNewConstMetric(waitSeconds, prometheus.CounterValue, stats.WaitDuration.Seconds())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	waiting, active, err := c.room.Population(ctx)
	if ok("redis", err) {
		gauge(queueWaiting, float64(waiting))
		gauge(queueActive, float64(active))
	}
	var count, age float64
	err = c.db.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(TIMESTAMPDIFF(MICROSECOND,MIN(expires_at),UTC_TIMESTAMP(6)),0)
 FROM orders WHERE status='held' AND expires_at<=UTC_TIMESTAMP(6)`).Scan(&count, &age)
	if ok("holds", err) {
		gauge(overdue, count)
		gauge(oldestDue, age/1e6)
	}
	err = c.db.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(TIMESTAMPDIFF(MICROSECOND,MIN(enqueued_at),CURRENT_TIMESTAMP(6)),0)
 FROM outbox WHERE next_attempt IS NOT NULL`).Scan(&count, &age)
	if ok("outbox", err) {
		gauge(pending, count)
		gauge(oldestPending, max(0, age/1e6))
	}
}
