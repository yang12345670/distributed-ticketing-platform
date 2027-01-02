package events

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/trace"
	"ticketing/internal/telemetry"
)

// A batch may contain messages from different traces. Give each sampled
// message its own producer and consumer spans around the shared I/O.
func traceBatch(ctx context.Context, batch []kafka.Message, produce bool) []trace.Span {
	var spans []trace.Span
	for i := range batch {
		m := &batch[i]
		if produce {
			if !bytes.Contains(m.Value, []byte(`"traceparent"`)) {
				continue
			}
			var e struct {
				Parent string `json:"traceparent"`
			}
			if json.Unmarshal(m.Value, &e) != nil {
				continue
			}
			child, span := telemetry.Remote(ctx, e.Parent, "kafka.publish", trace.SpanKindProducer)
			if span != nil {
				m.Headers = append(m.Headers, kafka.Header{Key: "traceparent", Value: []byte(telemetry.Parent(child))})
				spans = append(spans, span)
			}
		} else {
			for _, h := range m.Headers {
				if h.Key != "traceparent" {
					continue
				}
				_, span := telemetry.Remote(ctx, string(h.Value), "kafka.project", trace.SpanKindConsumer)
				if span != nil {
					spans = append(spans, span)
				}
				break
			}
		}
	}
	return spans
}

func finishBatch(spans []trace.Span, err error) {
	for _, s := range spans {
		telemetry.Finish(s, err)
	}
}
