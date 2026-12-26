package kafka

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func recordConsumeSpans(t *testing.T) *tracetest.SpanRecorder {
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

// A poison TaskCompleted gets a failed consume span under the producer's
// trace, a producer span for the dead letter, and no payload text in the log,
// the spans or the x-dlq-error header.
func TestPoisonMessageIsTracedAndNeverQuotesThePayload(t *testing.T) {
	recorder := recordConsumeSpans(t)
	const secret = "jane.doe@example.com"
	data := pickData("order-1")
	data["line_no"] = secret
	msg := fcMsg(1, taskCompletedCE(t, "evt-1", data))
	msg.Headers = []kafkago.Header{{Key: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")}}

	f := newTaskCompletedFixture(&fakeConfirmer{}, msg)
	var logs bytes.Buffer
	f.consumer.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	if err := f.consumer.settle(context.Background(), msg); err != nil {
		t.Fatalf("settle: %v", err)
	}

	spans := map[trace.SpanKind]sdktrace.ReadOnlySpan{}
	for _, s := range recorder.Ended() {
		spans[s.SpanKind()] = s
		if strings.Contains(s.Status().Description, "jane") {
			t.Errorf("span status quotes the payload: %s", s.Status().Description)
		}
	}
	consume, publish := spans[trace.SpanKindConsumer], spans[trace.SpanKindProducer]
	if consume == nil || publish == nil {
		t.Fatalf("spans = %v, want a consume and a publish span", recorder.Ended())
	}
	if consume.Status().Code != codes.Error || consume.Parent().SpanID().String() != "00f067aa0ba902b7" {
		t.Errorf("consume span status/parent = %v / %v", consume.Status(), consume.Parent().SpanID())
	}
	if publish.Parent().SpanID() != consume.SpanContext().SpanID() {
		t.Errorf("dead-letter span parent = %v, want the consume span", publish.Parent().SpanID())
	}
	dead := f.dlq.messages()
	if len(dead) != 1 {
		t.Fatalf("dead letters = %d", len(dead))
	}
	for _, h := range dead[0].Headers {
		if strings.Contains(string(h.Value), "jane") {
			t.Errorf("header %s quotes the payload: %s", h.Key, h.Value)
		}
	}
	if strings.Contains(logs.String(), "jane") {
		t.Errorf("log quotes the payload: %s", logs.String())
	}
}

// A message a consumer commits past still marks its span as failed.
func TestSkippedMessageFailsItsSpan(t *testing.T) {
	recorder := recordConsumeSpans(t)
	c := &SlotPlanConsumer{Logger: quietLogger()}
	reader := &fakeReader{queue: []kafkago.Message{{Topic: SlotPlanTopic, Value: []byte("not json")}}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handle := func(ctx context.Context, msg kafkago.Message) error {
		defer cancel()
		return c.Handle(ctx, msg)
	}
	_ = runConsumer(ctx, reader, handle, c.Logger, nil, "slotting-optimization", "slot plan")

	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Status().Code != codes.Error {
		t.Fatalf("spans = %v, want one failed consume span", spans)
	}
}
