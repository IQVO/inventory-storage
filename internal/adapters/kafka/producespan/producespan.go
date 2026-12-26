// Package producespan is the producer span of a message written to Kafka: one
// span per message, with the message carrying that span's trace context.
package producespan

import (
	"context"
	"slices"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/claudioed/inventory-storage/internal/adapters/kafka/producespan"

// Start opens a "kafka.publish <topic>" span under ctx's span and returns msg
// with a copy of its headers carrying the new span's context. end records the
// write's outcome and ends the span.
func Start(ctx context.Context, topic string, msg kafkago.Message) (kafkago.Message, func(error)) {
	ctx, span := otel.Tracer(tracerName).Start(ctx, "kafka.publish "+topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(topic),
			semconv.MessagingOperationName("publish"),
		),
	)
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	msg.Headers = slices.Clone(msg.Headers)
	for _, key := range carrier.Keys() {
		header := kafkago.Header{Key: key, Value: []byte(carrier[key])}
		if i := slices.IndexFunc(msg.Headers, func(h kafkago.Header) bool { return h.Key == key }); i >= 0 {
			msg.Headers[i] = header
		} else {
			msg.Headers = append(msg.Headers, header)
		}
	}
	return msg, func(err error) {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}
}

// Remote returns ctx carrying the trace context stored in headers, the parent
// of a message published later than the work that produced it.
func Remote(ctx context.Context, headers []kafkago.Header) context.Context {
	carrier := propagation.MapCarrier{}
	for _, h := range headers {
		carrier[h.Key] = string(h.Value)
	}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// Write publishes msg with write inside its own producer span.
func Write(ctx context.Context, write func(context.Context, ...kafkago.Message) error, topic string, msg kafkago.Message) error {
	msg, end := Start(ctx, topic, msg)
	err := write(ctx, msg)
	end(err)
	return err
}
