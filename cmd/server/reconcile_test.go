package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"ticketing/internal/reconcile"
)

func TestReconciliationMetrics(t *testing.T) {
	m := &reconciliationCollector{healthy: true}
	m.state.CheckedAt = time.Unix(100, 0)
	m.state.Last = &reconcile.Report{
		Orders: 15, CompletedAt: time.Unix(90, 0),
		Findings: map[string]int64{"payment": 2},
		Examples: []reconcile.Example{{Category: "payment", Reason: "missing_payment", OrderID: "private-order"}},
	}
	h := instrument(http.NotFoundHandler(), m)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	text := w.Body.String()
	if w.Code != 200 || strings.Contains(text, "private-order") {
		t.Fatal("invalid metrics or leaked example")
	}
	for _, sample := range []string{
		"ticketing_reconciliation_worker_up 1",
		"ticketing_reconciliation_page_timestamp_seconds 100",
		"ticketing_reconciliation_completed_timestamp_seconds 90",
		`ticketing_reconciliation_findings{category="payment",phase="last"} 2`,
		`ticketing_reconciliation_checked{phase="last"} 15`,
	} {
		if !strings.Contains(text, sample) {
			t.Errorf("missing %q", sample)
		}
	}
}
