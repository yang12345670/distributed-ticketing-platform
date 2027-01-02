// Package telemetry exports sampled booking traces. Resource names, operation
// names and status codes are bounded. No session, request key, SQL or payload
// is attached to a span.
package telemetry

import (
	"context"
	"fmt"
	"math"
	"net/url"
	"os"
	"strconv"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const instrumentation = "ticketing"

var propagationFormat propagation.TraceContext

// Configure is called once before any workers or requests start.
// Without an explicit endpoint, tracing has no network or export workers.
func Configure(ctx context.Context) (*sdk.TracerProvider, error) {
	endpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if endpoint == "" {
		return nil, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("invalid OTEL_EXPORTER_OTLP_ENDPOINT")
	}
	fraction := 0.05
	if v := os.Getenv("OTEL_TRACES_SAMPLER_ARG"); v != "" {
		fraction, err = strconv.ParseFloat(v, 64)
		if err != nil || math.IsNaN(fraction) || fraction < 0 || fraction > 1 {
			return nil, fmt.Errorf("OTEL_TRACES_SAMPLER_ARG must be a fraction in [0,1]")
		}
	}
	exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithTimeout(3*time.Second))
	if err != nil {
		return nil, err
	}
	host, _ := os.Hostname()
	provider := sdk.NewTracerProvider(
		sdk.WithResource(resource.NewSchemaless(attribute.String("service.name", "soundstage"), attribute.String("service.instance.id", host))),
		sdk.WithSampler(sdk.ParentBased(sdk.TraceIDRatioBased(fraction))),
		sdk.WithBatcher(exporter, sdk.WithBatchTimeout(time.Second)))
	otel.SetTracerProvider(provider)
	return provider, nil
}

func Server(ctx context.Context, carrier propagation.TextMapCarrier) (context.Context, trace.Span) {
	return otel.Tracer(instrumentation).Start(propagationFormat.Extract(ctx, carrier), "HTTP request", trace.WithSpanKind(trace.SpanKindServer))
}

// Child starts a span only for sampled requests.
func Child(ctx context.Context, name string) (context.Context, func(error)) {
	if !trace.SpanContextFromContext(ctx).IsSampled() {
		return ctx, noop
	}
	child, span := otel.Tracer(instrumentation).Start(ctx, name)
	return child, func(err error) { Finish(span, err) }
}

func noop(error) {}

func Finish(span trace.Span, err error) {
	if err != nil {
		span.SetStatus(codes.Error, "operation failed")
	}
	span.End()
}

// Parent forwards only a sampled W3C traceparent. Tracestate and baggage
// must never cross the durable outbox boundary.
func Parent(ctx context.Context) string {
	if !trace.SpanContextFromContext(ctx).IsSampled() {
		return ""
	}
	c := propagation.MapCarrier{}
	propagationFormat.Inject(ctx, c)
	return c.Get("traceparent")
}

func Remote(ctx context.Context, parent, name string, kind trace.SpanKind) (context.Context, trace.Span) {
	if parent == "" {
		return ctx, nil
	}
	child := propagationFormat.Extract(ctx, propagation.MapCarrier{"traceparent": parent})
	sc := trace.SpanContextFromContext(child)
	if !sc.IsRemote() || !sc.IsSampled() {
		return ctx, nil
	}
	return otel.Tracer(instrumentation).Start(child, name, trace.WithSpanKind(kind))
}
