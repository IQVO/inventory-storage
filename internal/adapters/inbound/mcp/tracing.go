package mcp

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/claudioed/inventory-storage/internal/adapters/inbound/mcp"

// toolSpanNames bounds the tool name on a span: the name is chosen by the
// client, so anything this server does not offer reports as "unknown".
var toolSpanNames = map[string]bool{
	"check_availability":                 true,
	"get_bin_occupancy":                  true,
	"revoke_reservation":                 true,
	"list_count_overages":                true,
	"reconcile_count_overage":            true,
	"get_relocation":                     true,
	"get_container":                      true,
	"list_held_stock":                    true,
	"get_inventory_flow_accuracy_report": true,
}

// traceToolCalls opens one span per tools/call, including the calls the SDK
// refuses before a handler runs. Error text is never recorded: it can quote the
// caller's arguments.
func traceToolCalls(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		call, ok := req.(*mcp.CallToolRequest)
		if !ok {
			return next(ctx, method, req)
		}
		name := call.Params.Name
		if !toolSpanNames[name] {
			name = "unknown"
		}
		ctx, span := otel.Tracer(tracerName).Start(ctx, "mcp.tool "+name,
			trace.WithAttributes(attribute.String("mcp.tool.name", name)))
		defer span.End()

		result, err := next(ctx, method, req)
		res, isCall := result.(*mcp.CallToolResult)
		if err != nil || (isCall && res.IsError) {
			span.SetStatus(codes.Error, "tool call failed")
		}
		return result, err
	}
}
