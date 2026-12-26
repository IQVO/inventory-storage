package mcp

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

// The reports client sends its query but the client span does not carry it.
func TestReportsClientSpanCarriesNoQueryString(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	var sent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sent = r.URL.RawQuery
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	if _, err := NewReportsRESTClient(srv.URL, nil).GetFlowAccuracy(context.Background(),
		FlowAccuracyQuery{From: "a", To: "b", SKU: "s3cret"}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sent, "s3cret") {
		t.Fatalf("query was not sent: %q", sent)
	}
	spans := rec.Ended()
	if len(spans) != 1 || strings.Contains(fmt.Sprint(spans[0].Attributes()), "s3cret") {
		t.Errorf("spans carry the query: %v", spans)
	}
}
