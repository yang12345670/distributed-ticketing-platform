package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsNormalizeRoutesAndExcludeConflicts(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/orders/{id}/pay", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("POST /api/orders", func(w http.ResponseWriter, r *http.Request) {
		if r.Context().Err() != nil {
			return
		}
		if r.URL.RawQuery != "" {
			w.WriteHeader(409)
			return
		}
		w.WriteHeader(200)
	})
	h := instrument(mux)
	for _, path := range []string{"/api/orders", "/api/orders?conflict", "/api/orders/private-order-id/pay"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", path, nil))
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, "POST", "/api/orders", nil))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	metrics := w.Body.String()
	if strings.Contains(metrics, "private-order-id") || w.Code != 200 {
		t.Fatal("invalid scrape or variable route label")
	}
	for _, sample := range []string{
		`ticketing_http_requests_total{code="499",method="POST",route="/api/orders"} 1`,
		`ticketing_http_requests_total{code="200",method="POST",route="/api/orders"} 1`,
		`ticketing_http_requests_total{code="409",method="POST",route="/api/orders"} 1`,
		`ticketing_http_requests_total{code="200",method="POST",route="/api/orders/{id}/pay"} 1`,
		`ticketing_reservation_duration_seconds_count 1`,
	} {
		if !strings.Contains(metrics, sample) {
			t.Errorf("missing %s", sample)
		}
	}
}
