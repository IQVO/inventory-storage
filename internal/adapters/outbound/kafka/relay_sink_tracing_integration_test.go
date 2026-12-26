//go:build integration

package kafka_test

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	kafkaadapter "github.com/claudioed/inventory-storage/internal/adapters/outbound/kafka"
)

// The relay sends one producer span per message, parented on the trace context
// stored with the outbox row.
func TestRelaySink_OneProducerSpanPerMessage(t *testing.T) {
	brokers := startPartitionKeyBroker(t)
	topic := uniquePartitionKeyTopic(t)
	createTopicWithPartitions(t, brokers, topic, 1)

	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})

	sink := kafkaadapter.NewRelaySink(brokers)
	defer func() { _ = sink.Close() }()
	msg := kafkaadapter.Encoded{Topic: topic, Key: []byte("k"), Value: []byte("v")}
	if err := sink.Send(context.Background(), msg, msg); err != nil {
		t.Fatal(err)
	}

	var producers int
	for _, s := range recorder.Ended() {
		if s.SpanKind() == trace.SpanKindProducer && s.Name() == "kafka.publish "+topic {
			producers++
		}
	}
	if producers != 2 {
		t.Fatalf("producer spans = %d, want 2", producers)
	}
}
