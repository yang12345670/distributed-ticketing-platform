package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"ticketing/internal/telemetry"
)

func TestTraceAPIPropagationAndPrivacy(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdk.NewTracerProvider(sdk.WithSpanProcessor(recorder), sdk.WithSampler(sdk.ParentBased(sdk.AlwaysSample())))
	defer provider.Shutdown(context.Background())
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(previous)

	const traceID = "0123456789abcdef0123456789abcdef"
	const parentID = "0123456789abcdef"
	const route = "POST /api/orders/{id}/cancel"
	var durableParent string
	mux := http.NewServeMux()
	mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
		ctx, finish := telemetry.Child(r.Context(), "booking.cancelled")
		durableParent = telemetry.Parent(ctx)
		finish(errors.New("sensitive-order-error"))
		fail(w, 503, "sensitive-response")
	})
	handler := instrument(traceAPI(mux))
	request := func(flags string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", "/api/orders/sensitive-id/cancel?token=sensitive-query", strings.NewReader("sensitive-body"))
		r.Header.Set("Authorization", "Bearer sensitive-token")
		r.Header.Set("Idempotency-Key", "sensitive-key")
		r.Header.Set("Traceparent", "00-"+traceID+"-"+parentID+"-"+flags)
		r.Header.Set("Tracestate", "vendor=opaque")
		r.Header.Set("Baggage", "customer=sensitive-baggage")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 503 || r.Pattern != route {
			t.Fatal("tracing changed the response status or route")
		}
		return w
	}

	if request("01").Header().Get("X-Trace-ID") != traceID {
		t.Fatal("sampled upstream trace ID not returned")
	}
	spans := recorder.Ended()
	if len(spans) != 2 {
		t.Fatalf("got %d spans", len(spans))
	}
	child, server := spans[0], spans[1]
	if server.Name() != route || server.SpanKind() != trace.SpanKindServer || !server.Parent().IsRemote() ||
		server.Parent().SpanID().String() != parentID || server.SpanContext().TraceID().String() != traceID ||
		server.Status().Code != codes.Error || server.Status().Description != "server error" {
		t.Fatal("HTTP span does not match the incoming context, route and status")
	}
	tags := map[string]any{}
	for _, a := range server.Attributes() {
		tags[string(a.Key)] = a.Value.AsInterface()
	}
	if tags["http.route"] != route || tags["http.response.status_code"] != int64(503) {
		t.Fatal("missing HTTP route or response code")
	}
	if child.Name() != "booking.cancelled" || child.Parent().SpanID() != server.SpanContext().SpanID() ||
		child.SpanContext().TraceID() != server.SpanContext().TraceID() ||
		durableParent != "00-"+traceID+"-"+child.SpanContext().SpanID().String()+"-01" {
		t.Fatal("expected only the booking span's sampled traceparent across the outbox boundary")
	}
	raw, err := json.Marshal(tracetest.SpanStubsFromReadOnlySpans(spans))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "sensitive-") {
		t.Fatal("HTTP span exposed a private field")
	}

	recorder.Reset()
	if request("00").Header().Get("X-Trace-ID") != "" || durableParent != "" {
		t.Fatal("unsampled request propagated a sampled context")
	}
	for _, path := range []string{"/api/health", "/metrics", "/index.html"} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Header().Get("X-Trace-ID") != "" {
			t.Errorf("unexpected trace header for %s", path)
		}
	}
	if len(recorder.Started()) != 0 {
		t.Fatal("recorded an unsampled request or probe")
	}
}
