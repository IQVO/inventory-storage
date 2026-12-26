package facilitycache

import (
	"context"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// A bad facility event, even during the boot replay, gets a consume span, and its
// error, which becomes x-dlq-error, never quotes the payload.
func TestMalformedEventIsTracedAndItsErrorQuotesNothing(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	value := []byte(`{"specversion":"1.0","id":"e1","source":"/s","type":"` + typeZoneRegistered +
		`","datacontenttype":"application/json","data":{"zoneId":"z","hazmat":"jane.doe@example.com"}}`)
	c := newTestConsumer([]kafkago.Message{{Topic: Topic, Value: value}}, targetOffsets{0: 1})

	if err := c.apply(value); err == nil || strings.Contains(err.Error(), "jane") {
		t.Fatalf("apply error must exist and quote nothing: %v", err)
	}
	_ = c.Run(context.Background()) // ends with the reader's error

	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].SpanKind() != trace.SpanKindConsumer || strings.Contains(spans[0].Status().Description, "jane") {
		t.Fatalf("spans = %v, want one failed consume span", spans)
	}
}
