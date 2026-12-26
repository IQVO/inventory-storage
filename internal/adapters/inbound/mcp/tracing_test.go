package mcp

import (
	"context"
	"errors"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

// One span per tools/call, including refused ones, with a bounded name and no
// error text.
func TestEveryToolCallGetsOneSpan(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	server := sdk.NewServer(&sdk.Implementation{Name: "t", Version: "1"}, nil)
	server.AddReceivingMiddleware(traceToolCalls)
	addTool(server, &sdk.Tool{Name: "get_container"}, func(context.Context, struct{}) (struct{}, error) {
		return struct{}{}, errors.New("secret jane.doe@example.com")
	})

	ctx := context.Background()
	clientSide, serverSide := sdk.NewInMemoryTransports()
	if _, err := server.Connect(ctx, serverSide, nil); err != nil {
		t.Fatal(err)
	}
	session, err := sdk.NewClient(&sdk.Implementation{Name: "c", Version: "1"}, nil).Connect(ctx, clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = session.Close() }()

	_, _ = session.CallTool(ctx, &sdk.CallToolParams{Name: "get_container"})
	_, _ = session.CallTool(ctx, &sdk.CallToolParams{Name: "client-chosen-name"})

	spans := recorder.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	for i, want := range []string{"mcp.tool get_container", "mcp.tool unknown"} {
		if spans[i].Name() != want || spans[i].Status().Code != codes.Error || spans[i].Status().Description != "tool call failed" {
			t.Errorf("span %d = %q %v", i, spans[i].Name(), spans[i].Status())
		}
	}
}

// Every tool the server offers reports under its own name.
func TestToolSpanNamesCoverTheOfferedTools(t *testing.T) {
	ctx := context.Background()
	clientSide, serverSide := sdk.NewInMemoryTransports()
	if _, err := NewServer(Deps{Reports: NewReportsRESTClient("http://reports", nil)}).Connect(ctx, serverSide, nil); err != nil {
		t.Fatal(err)
	}
	session, err := sdk.NewClient(&sdk.Implementation{Name: "c", Version: "1"}, nil).Connect(ctx, clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = session.Close() }()
	listed, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Tools) != len(toolSpanNames) {
		t.Errorf("server offers %d tools, toolSpanNames has %d", len(listed.Tools), len(toolSpanNames))
	}
	for _, tool := range listed.Tools {
		if !toolSpanNames[tool.Name] {
			t.Errorf("tool %q is missing from toolSpanNames", tool.Name)
		}
	}
}
