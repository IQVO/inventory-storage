package mcp_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	inboundmcp "github.com/claudioed/inventory-storage/internal/adapters/inbound/mcp"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/events"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// list_count_overages and reconcile_count_overage (ADR 0057) over in-memory
// repos, through the real Streamable HTTP handler.

const toolBin = shared.BinId("WH1-STOR-AMB-A01-01-01-A")

type overageTools struct {
	url      string
	stock    *memory.StockRepo
	overages *memory.CountOverageRepo
}

// newOverageToolServer seeds one OPEN overage of 5 (no SKU) and one of 2 for
// SKU-A, in a bin of capacity 20, and serves the pair; wire == false leaves the
// use cases nil.
func newOverageToolServer(t *testing.T, wire bool) overageTools {
	t.Helper()
	ctx := context.Background()
	stockRepo, locations, overages := memory.NewStockRepo(), memory.NewLocationRepo(), memory.NewCountOverageRepo()
	clock := memory.NewFixedClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	bin, err := location.NewBin(toolBin, 20)
	if err != nil {
		t.Fatal(err)
	}
	_ = locations.Save(ctx, bin)
	for i, sku := range []shared.SKU{"", "SKU-A"} {
		id, _ := overages.NextID(ctx)
		qty := shared.Quantity(5)
		if sku != "" {
			qty = 2
		}
		o, err := stock.NewCountOverage(id, stock.OverageSource{CountID: "cc-1", BinID: toolBin, SKU: sku, Quantity: qty}, clock.Now().Add(time.Duration(i)*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		_ = overages.Save(ctx, o)
	}
	deps := inboundmcp.Deps{}
	if wire {
		deps.ListCountOverages = &usecases.ListCountOverages{Overages: overages}
		deps.ReconcileCountOverage = &usecases.ReconcileCountOverage{
			Overages: overages, Stock: stockRepo, Locations: locations, Events: events.NewBufferedPublisher(), Clock: clock,
		}
	}
	srv := httptest.NewServer(inboundmcp.Handler(inboundmcp.NewServer(deps)))
	t.Cleanup(srv.Close)
	return overageTools{url: srv.URL, stock: stockRepo, overages: overages}
}

func callTool(t *testing.T, url, name string, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	res, err := connect(t, url).CallTool(context.Background(), &sdk.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("call %s: %v", name, err)
	}
	return res
}

func TestListCountOverages_DefaultsToTheOpenOnesOldestFirst(t *testing.T) {
	srv := newOverageToolServer(t, true)
	items := heldItems(t, callTool(t, srv.url, "list_count_overages", map[string]any{}))
	if len(items) != 2 || items[0]["quantity"] != float64(5) || items[1]["sku"] != "SKU-A" {
		t.Fatalf("items = %v, want the two OPEN overages, oldest first", items)
	}
	if items[0]["state"] != "OPEN" || items[0]["binId"] != string(toolBin) || items[0]["countId"] != "cc-1" || items[0]["detectedAt"] != "2026-12-12T12:00:00Z" {
		t.Fatalf("first = %v", items[0])
	}
}

func TestListCountOverages_Filters(t *testing.T) {
	srv := newOverageToolServer(t, true)
	reject := callTool(t, srv.url, "reconcile_count_overage", map[string]any{"overageId": "co-1", "decision": "REJECT"})
	if reject.IsError {
		t.Fatalf("reject: %s", toolErrorText(reject))
	}
	for name, tc := range map[string]struct {
		args map[string]any
		want int
	}{
		"open by default": {map[string]any{}, 1},
		"rejected":        {map[string]any{"state": "REJECTED"}, 1},
		"approved":        {map[string]any{"state": "APPROVED"}, 0},
		"by bin":          {map[string]any{"binId": string(toolBin)}, 1},
		"other bin":       {map[string]any{"binId": "OTHER-BIN"}, 0},
	} {
		if got := len(heldItems(t, callTool(t, srv.url, "list_count_overages", tc.args))); got != tc.want {
			t.Errorf("%s = %d items, want %d", name, got, tc.want)
		}
	}
}

func TestListCountOverages_UnknownStateIsAToolError(t *testing.T) {
	srv := newOverageToolServer(t, true)
	if res := callTool(t, srv.url, "list_count_overages", map[string]any{"state": "CLOSED"}); !res.IsError {
		t.Errorf("want a tool error, got %v", res.StructuredContent)
	}
}

func TestReconcileCountOverage_ApproveBooksAndIsFinal(t *testing.T) {
	srv := newOverageToolServer(t, true)

	res := callTool(t, srv.url, "reconcile_count_overage", map[string]any{"overageId": "co-1", "decision": "APPROVE", "sku": "SKU-N", "note": "found"})
	if res.IsError {
		t.Fatalf("approve: %s", toolErrorText(res))
	}
	got := plainJSON(res.StructuredContent.(map[string]any))
	if got["state"] != "APPROVED" || got["sku"] != "SKU-N" || got["quantity"] != float64(5) || got["stockUnitId"] == "" || got["note"] != "found" {
		t.Fatalf("settled overage = %v", got)
	}
	units, _ := srv.stock.FindByBin(context.Background(), toolBin)
	if len(units) != 1 || units[0].SKU() != "SKU-N" || units[0].Quantity().Int() != 5 {
		t.Fatalf("booked units = %v", units)
	}

	again := callTool(t, srv.url, "reconcile_count_overage", map[string]any{"overageId": "co-1", "decision": "REJECT"})
	if !again.IsError || toolErrorText(again) == "" {
		t.Fatalf("a second decision must be a tool error, got %v", again.StructuredContent)
	}
}

func TestReconcileCountOverage_Refusals(t *testing.T) {
	srv := newOverageToolServer(t, true)
	for name, args := range map[string]map[string]any{
		"no overage id":     {"decision": "REJECT"},
		"unknown overage":   {"overageId": "co-nope", "decision": "REJECT"},
		"bad decision":      {"overageId": "co-1", "decision": "MAYBE"},
		"no sku to approve": {"overageId": "co-1", "decision": "APPROVE"},
		"other sku":         {"overageId": "co-2", "decision": "APPROVE", "sku": "SKU-B"},
	} {
		if res := callTool(t, srv.url, "reconcile_count_overage", args); !res.IsError {
			t.Errorf("%s: want a tool error, got %v", name, res.StructuredContent)
		}
	}
	if open := heldItems(t, callTool(t, srv.url, "list_count_overages", map[string]any{})); len(open) != 2 {
		t.Fatalf("a refused decision changed the overages: %v", open)
	}
}

func TestCountOverageTools_NotWired(t *testing.T) {
	srv := newOverageToolServer(t, false)
	if res := callTool(t, srv.url, "list_count_overages", map[string]any{}); !res.IsError {
		t.Error("list_count_overages without its use case must be a tool error")
	}
	if res := callTool(t, srv.url, "reconcile_count_overage", map[string]any{"overageId": "co-1", "decision": "REJECT"}); !res.IsError {
		t.Error("reconcile_count_overage without its use case must be a tool error")
	}
}
