package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"ticketing/internal/reconcile"
)

// The maintenance command bypasses schema initialization so a read-only
// operator account can inspect the original records without changing them.
func runFullReconciliation(ctx context.Context, db *sql.DB) int {
	r, err := reconcile.Full(ctx, db)
	if err != nil {
		slog.Error("full reconciliation failed", "error", err)
		return 2
	}
	if err = json.NewEncoder(os.Stdout).Encode(r); err != nil {
		slog.Error("write reconciliation report", "error", err)
		return 2
	}
	if !r.Clean() {
		return 1
	}
	return 0
}

type reconciliationCollector struct {
	mu      sync.Mutex
	state   reconcile.State
	healthy bool
}

func startReconciliation(ctx context.Context, db *sql.DB, workers *sync.WaitGroup) *reconciliationCollector {
	interval := positive("RECONCILE_INTERVAL_SECONDS", 10)
	grace := positive("RECONCILE_GRACE_SECONDS", 60)
	limit := positive("RECONCILE_BATCH_SIZE", 256)
	if limit > 4096 {
		log.Fatal("RECONCILE_BATCH_SIZE cannot exceed 4096")
	}
	c := new(reconciliationCollector)
	workers.Go(func() {
		for ctx.Err() == nil {
			step, cancel := context.WithTimeout(ctx, 5*time.Second)
			state, _, err := reconcile.Step(step, db, interval, grace, limit)
			cancel()
			if ctx.Err() != nil {
				return
			}
			c.mu.Lock()
			c.healthy = err == nil
			if c.healthy {
				c.state = state
			}
			c.mu.Unlock()
			if err != nil {
				slog.Error("reconciliation page failed", "error", err)
			}
			for _, sample := range state.NewExamples {
				slog.Warn("reconciliation discrepancy", "category", sample.Category, "reason", sample.Reason, "order_id", sample.OrderID, "seat_id", sample.SeatID)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Duration(interval) * time.Second):
			}
		}
	})
	return c
}

var (
	reconcileUp       = metric("reconciliation_worker_up", "Whether this replica last read or advanced the shared checkpoint successfully.")
	reconcileCheck    = metric("reconciliation_page_timestamp_seconds", "When the most recent page began, or zero before the first page.")
	reconcileFinished = metric("reconciliation_completed_timestamp_seconds", "When the latest sweep completed, or zero before the first completed sweep.")
	reconcileIssues   = metric("reconciliation_findings", "Failed reconciliation checks by sweep and category.", "phase", "category")
	reconcileChecked  = metric("reconciliation_checked", "Orders checked in this sweep.", "phase")
	reconcilePending  = metric("reconciliation_pending", "Orders awaiting asynchronous delivery within the configured grace period.", "phase")
)

func (c *reconciliationCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{reconcileUp, reconcileCheck, reconcileFinished, reconcileIssues, reconcileChecked, reconcilePending} {
		ch <- d
	}
}

// Serve a cached snapshot. Scrapes never scan the order history.
func (c *reconciliationCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	s, healthy := c.state, c.healthy
	c.mu.Unlock()
	gauge := func(d *prometheus.Desc, v int64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, float64(v), labels...)
	}
	var up, checked, completed int64
	if healthy {
		up = 1
	}
	if !s.CheckedAt.IsZero() {
		checked = s.CheckedAt.Unix()
	}
	emit := func(phase string, r reconcile.Report) {
		gauge(reconcileChecked, r.Orders, phase)
		gauge(reconcilePending, r.Pending, phase)
		for _, category := range []string{"order", "inventory", "payment", "delivery", "ticket"} {
			gauge(reconcileIssues, r.Findings[category], phase, category)
		}
	}
	emit("current", s.Current.Report)
	if s.Last != nil {
		completed = s.Last.CompletedAt.Unix()
		emit("last", *s.Last)
	}
	gauge(reconcileUp, up)
	gauge(reconcileCheck, checked)
	gauge(reconcileFinished, completed)
}
