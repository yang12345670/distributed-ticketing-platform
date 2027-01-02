package events

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestTraceBatchParents(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdk.NewTracerProvider(sdk.WithSpanProcessor(recorder), sdk.WithSampler(sdk.AlwaysSample()))
	defer provider.Shutdown(context.Background())
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(previous)

	// The same Kafka write can contain different buyers, unsampled events
	// and historical outbox rows without any tracing fields.
	const first = "00-11111111111111111111111111111111-aaaaaaaaaaaaaaaa-01"
	const second = "00-22222222222222222222222222222222-bbbbbbbbbbbbbbbb-01"
	const unsampled = "00-33333333333333333333333333333333-cccccccccccccccc-00"
	message := func(parent string) kafka.Message {
		payload, err := json.Marshal(Event{Traceparent: parent, OrderID: "sensitive-order", Owner: "sensitive-owner"})
		if err != nil {
			t.Fatal(err)
		}
		return kafka.Message{Key: []byte("sensitive-key"), Value: payload}
	}
	batch := []kafka.Message{message(first), message(""), message(unsampled), message(second), message("malformed"), {Value: []byte(`{"traceparent":`)}}
	producers := traceBatch(t.Context(), batch, true)
	if len(producers) != 2 {
		t.Fatalf("got %d producer spans", len(producers))
	}
	finishBatch(producers, nil)
	for _, i := range []int{1, 2, 4, 5} {
		if len(batch[i].Headers) != 0 {
			t.Errorf("unexpected propagation for message %d", i)
		}
	}
	for i, index := range []int{0, 3} {
		sc := producers[i].SpanContext()
		expected := "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-01"
		headers := batch[index].Headers
		if len(headers) != 1 || headers[0].Key != "traceparent" || string(headers[0].Value) != expected {
			t.Fatalf("message %d did not carry its own producer context", index)
		}
	}

	// Consume in reverse order. The producer header must take precedence
	// over the older booking parent embedded in the outbox payload.
	incoming := []kafka.Message{
		batch[3], batch[0],
		{Headers: []kafka.Header{{Key: "traceparent", Value: []byte(unsampled)}}},
		{Headers: []kafka.Header{{Key: "traceparent", Value: []byte("invalid")}}},
		message(first),
	}
	consumers := traceBatch(t.Context(), incoming, false)
	if len(consumers) != 2 {
		t.Fatalf("got %d consumer spans", len(consumers))
	}
	finishBatch(consumers, errors.New("sensitive-database-error"))
	spans := recorder.Ended()
	if len(spans) != 4 {
		t.Fatalf("got %d ended spans", len(spans))
	}
	for i, parent := range []string{first, second} {
		producer, consumer := spans[i], spans[3-i]
		if producer.Name() != "kafka.publish" || producer.SpanKind() != trace.SpanKindProducer ||
			producer.Status().Code != codes.Unset || !producer.Parent().IsRemote() ||
			producer.Parent().TraceID().String() != parent[3:35] || producer.Parent().SpanID().String() != parent[36:52] ||
			producer.SpanContext().TraceID() != producer.Parent().TraceID() {
			t.Errorf("incorrect producer context for event %d", i)
		}
		if consumer.Name() != "kafka.project" || consumer.SpanKind() != trace.SpanKindConsumer ||
			!consumer.Parent().IsRemote() || consumer.Parent().SpanID() != producer.SpanContext().SpanID() ||
			consumer.SpanContext().TraceID() != producer.SpanContext().TraceID() ||
			consumer.Status().Code != codes.Error || consumer.Status().Description != "operation failed" {
			t.Errorf("incorrect consumer context or error status for event %d", i)
		}
	}
	raw, err := json.Marshal(tracetest.SpanStubsFromReadOnlySpans(spans))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "sensitive-") {
		t.Fatal("Kafka spans exposed a private value")
	}
}
