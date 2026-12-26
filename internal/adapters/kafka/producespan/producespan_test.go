package producespan_test

import (
	"context"
	"errors"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/inventory-storage/internal/adapters/kafka/producespan"
)

const storedTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func record(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})
	return recorder
}

func TestWriteParentsTheSpanOnTheStoredContextAndReplacesTheHeader(t *testing.T) {
	recorder := record(t)
	in := kafkago.Message{Headers: []kafkago.Header{{Key: "traceparent", Value: []byte(storedTraceparent)}}}

	var sent kafkago.Message
	write := func(_ context.Context, msgs ...kafkago.Message) error {
		sent = msgs[0]
		return nil
	}
	if err := producespan.Write(producespan.Remote(context.Background(), in.Headers), write, "topic-a", in); err != nil {
		t.Fatal(err)
	}

	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "kafka.publish topic-a" || spans[0].SpanKind() != trace.SpanKindProducer {
		t.Fatalf("spans = %v", spans)
	}
	sc := spans[0].SpanContext()
	if spans[0].Parent().SpanID().String() != "00f067aa0ba902b7" {
		t.Errorf("parent = %s", spans[0].Parent().SpanID())
	}
	want := "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-01"
	if len(sent.Headers) != 1 || string(sent.Headers[0].Value) != want {
		t.Errorf("sent headers = %v, want traceparent %s", sent.Headers, want)
	}
	if string(in.Headers[0].Value) != storedTraceparent {
		t.Error("the caller's headers were modified")
	}
}

func TestWriteRecordsTheFailure(t *testing.T) {
	recorder := record(t)
	boom := errors.New("broker down")
	err := producespan.Write(context.Background(), func(context.Context, ...kafkago.Message) error { return boom }, "topic-a", kafkago.Message{})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if spans := recorder.Ended(); len(spans) != 1 || spans[0].Status().Code != codes.Error {
		t.Fatalf("spans = %v", spans)
	}
}
