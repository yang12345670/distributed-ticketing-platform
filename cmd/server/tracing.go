package main

import (
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"net/http"
	"strings"
	"ticketing/internal/telemetry"
)

func traceAPI(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/") || r.URL.Path == "/api/health" {
			next.ServeHTTP(w, r)
			return
		}
		ctx, span := telemetry.Server(r.Context(), propagation.HeaderCarrier(r.Header))
		defer span.End()
		if sc := span.SpanContext(); sc.IsSampled() {
			w.Header().Set("X-Trace-ID", sc.TraceID().String())
		}
		traced := r.WithContext(ctx)
		ow := &observedWriter{ResponseWriter: w}
		next.ServeHTTP(ow, traced)
		// Copy only the matched route back for the outer metrics handler.
		r.Pattern = traced.Pattern
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		span.SetName(route)
		status := ow.status
		if status == 0 {
			status = 200
			if ctx.Err() != nil {
				status = 499
			}
		}
		span.SetAttributes(attribute.String("http.route", route), attribute.Int("http.response.status_code", status))
		if status >= 500 {
			span.SetStatus(codes.Error, "server error")
		}
	})
}
