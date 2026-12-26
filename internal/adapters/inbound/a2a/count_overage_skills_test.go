package a2a

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/events"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// list_count_overages and reconcile_count_overage (ADR 0057) over the wire.

const skillBin = shared.BinId("WH1-STOR-AMB-A01-01-01-A")

type overageHarness struct {
	deps  Deps
	stock *memory.StockRepo
}

func newOverageHarness(t *testing.T) *overageHarness {
	t.Helper()
	ctx := context.Background()
	stockRepo, locations, overages := memory.NewStockRepo(), memory.NewLocationRepo(), memory.NewCountOverageRepo()
	clock := memory.NewFixedClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	bin, err := location.NewBin(skillBin, 20)
	if err != nil {
		t.Fatal(err)
	}
	_ = locations.Save(ctx, bin)
	for _, sku := range []shared.SKU{"", "SKU-A"} {
		id, _ := overages.NextID(ctx)
		o, err := stock.NewCountOverage(id, stock.OverageSource{CountID: "cc-1", BinID: skillBin, SKU: sku, Quantity: 4}, clock.Now())
		if err != nil {
			t.Fatal(err)
		}
		_ = overages.Save(ctx, o)
	}
	return &overageHarness{
		stock: stockRepo,
		deps: Deps{
			ListCountOverages: &usecases.ListCountOverages{Overages: overages},
			ReconcileCountOverage: &usecases.ReconcileCountOverage{
				Overages: overages, Stock: stockRepo, Locations: locations, Events: events.NewBufferedPublisher(), Clock: clock,
			},
		},
	}
}

type overageEnvelope struct {
	Data *struct {
		CountOverages *[]struct {
			ID    string `json:"id"`
			SKU   string `json:"sku"`
			State string `json:"state"`
		} `json:"countOverages"`
		CountOverage *struct {
			ID          string `json:"id"`
			SKU         string `json:"sku"`
			State       string `json:"state"`
			Quantity    int    `json:"quantity"`
			StockUnitID string `json:"stockUnitId"`
		} `json:"countOverage"`
	} `json:"data"`
	Problem *struct {
		Type   string `json:"type"`
		Status int    `json:"status"`
	} `json:"problem"`
}

func skillReply(t *testing.T, deps Deps, skill string, args map[string]any) overageEnvelope {
	t.Helper()
	w := newWire(t, deps)
	resp, err := w.client.SendMessage(context.Background(), &a2a.SendMessageRequest{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewDataPart(map[string]any{"skill": skill, "arguments": args})),
	})
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	msg := resp.(*a2a.Message)
	raw, _ := json.Marshal(msg.Parts[0].Content.(a2a.Data).Value)
	var env overageEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("reply is not the skill envelope: %v (%s)", err, raw)
	}
	return env
}

func TestWireListCountOveragesDefaultsToOpen(t *testing.T) {
	h := newOverageHarness(t)
	env := skillReply(t, h.deps, skillListCountOverages, map[string]any{})
	if env.Problem != nil || env.Data == nil || env.Data.CountOverages == nil || len(*env.Data.CountOverages) != 2 {
		t.Fatalf("envelope = %+v", env)
	}
	if first := (*env.Data.CountOverages)[0]; first.State != "OPEN" || first.SKU != "" {
		t.Fatalf("first = %+v", first)
	}
	if env := skillReply(t, h.deps, skillListCountOverages, map[string]any{"state": "APPROVED", "binId": string(skillBin)}); env.Data == nil || len(*env.Data.CountOverages) != 0 {
		t.Fatalf("approved = %+v", env)
	}
}

func TestWireListCountOveragesProblems(t *testing.T) {
	h := newOverageHarness(t)
	if env := skillReply(t, h.deps, skillListCountOverages, map[string]any{"state": "CLOSED"}); env.Problem == nil || env.Problem.Status != 400 {
		t.Fatalf("bad state = %+v", env)
	}
	if env := skillReply(t, h.deps, skillListCountOverages, map[string]any{"nope": 1}); env.Problem == nil || env.Problem.Status != 400 {
		t.Fatalf("unknown argument = %+v", env)
	}
}

func TestWireReconcileApprovesBooksAndCloses(t *testing.T) {
	h := newOverageHarness(t)
	env := skillReply(t, h.deps, skillReconcileCountOverage, map[string]any{"overageId": "co-1", "decision": "APPROVE", "sku": "SKU-N"})
	o := env.Data.CountOverage
	if env.Problem != nil || o == nil || o.State != "APPROVED" || o.SKU != "SKU-N" || o.Quantity != 4 || o.StockUnitID == "" {
		t.Fatalf("envelope = %+v", env)
	}
	if units, _ := h.stock.FindByBin(context.Background(), skillBin); len(units) != 1 || units[0].SKU() != "SKU-N" {
		t.Fatalf("booked units = %v", units)
	}
	again := skillReply(t, h.deps, skillReconcileCountOverage, map[string]any{"overageId": "co-1", "decision": "REJECT"})
	if again.Problem == nil || again.Problem.Status != 409 || again.Problem.Type != problemTypeBase+"count-overage-closed" {
		t.Fatalf("second decision = %+v", again)
	}
}

func TestWireReconcileRejectBooksNothing(t *testing.T) {
	h := newOverageHarness(t)
	env := skillReply(t, h.deps, skillReconcileCountOverage, map[string]any{"overageId": "co-2", "decision": "REJECT", "note": "miscount"})
	if env.Problem != nil || env.Data.CountOverage.State != "REJECTED" || env.Data.CountOverage.StockUnitID != "" {
		t.Fatalf("envelope = %+v", env)
	}
	if units, _ := h.stock.FindByBin(context.Background(), skillBin); len(units) != 0 {
		t.Fatalf("a rejection booked %d units", len(units))
	}
}

func TestWireReconcileProblems(t *testing.T) {
	h := newOverageHarness(t)
	cases := map[string]struct {
		args   map[string]any
		status int
		slug   string
	}{
		"no overage id":    {map[string]any{"decision": "REJECT"}, 400, "invalid-argument"},
		"unknown overage":  {map[string]any{"overageId": "co-nope", "decision": "REJECT"}, 404, "count-overage-not-found"},
		"bad decision":     {map[string]any{"overageId": "co-1", "decision": "MAYBE"}, 422, "invalid-overage-decision"},
		"sku required":     {map[string]any{"overageId": "co-1", "decision": "APPROVE"}, 422, "overage-sku-required"},
		"sku mismatch":     {map[string]any{"overageId": "co-2", "decision": "APPROVE", "sku": "SKU-B"}, 422, "overage-sku-mismatch"},
		"note too long":    {map[string]any{"overageId": "co-1", "decision": "REJECT", "note": strings.Repeat("n", 501)}, 422, "overage-note-too-long"},
		"unknown argument": {map[string]any{"overageId": "co-1", "decision": "REJECT", "nope": 1}, 400, "invalid-argument"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			env := skillReply(t, h.deps, skillReconcileCountOverage, tc.args)
			if env.Problem == nil || env.Problem.Status != tc.status || env.Problem.Type != problemTypeBase+tc.slug {
				t.Fatalf("got %+v, want %d %s", env.Problem, tc.status, tc.slug)
			}
		})
	}
}

func TestWireCountOverageSkillsNotConfigured(t *testing.T) {
	for _, skill := range []string{skillListCountOverages, skillReconcileCountOverage} {
		env := skillReply(t, Deps{}, skill, map[string]any{"overageId": "co-1", "decision": "REJECT"})
		if env.Problem == nil || env.Problem.Status != 503 || env.Problem.Type != problemTypeBase+"skill-not-configured" {
			t.Errorf("%s without its use case = %+v", skill, env)
		}
	}
}

// Every typed error the new skills can answer keeps the status the REST
// adapter gives it.
func TestCountOverageProblemClassificationMatchesTheRESTAdapter(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		slug   string
	}{
		{usecases.ErrCountOverageNotFound, 404, "count-overage-not-found"},
		{stock.ErrCountOverageClosed, 409, "count-overage-closed"},
		{stock.ErrInvalidOverageDecision, 422, "invalid-overage-decision"},
		{stock.ErrOverageSKURequired, 422, "overage-sku-required"},
		{stock.ErrOverageSKUMismatch, 422, "overage-sku-mismatch"},
		{stock.ErrOverageNoteTooLong, 422, "overage-note-too-long"},
		{location.ErrBinFull, 409, "bin-full"},
		{usecases.ErrBinNotFound, 404, "bin-not-found"},
		{usecases.ErrBinSiteUnknown, 409, "bin-site-unknown"},
		{usecases.ErrHazmatZoneRequired, 409, "hazmat-zone-required"},
		{usecases.ErrTemperatureClassMismatch, 409, "temperature-class-mismatch"},
		{usecases.ErrLocationClassificationUnavailable, 409, "location-classification-unavailable"},
		{usecases.ErrHazmatClassIncompatible, 409, "hazmat-class-incompatible"},
		{usecases.ErrAutomatedStorageRequiresContainer, 409, "automated-storage-requires-container"},
	} {
		p := problemFromUseCase(context.Background(), tc.err)
		if p.Status != tc.status || p.Type != problemTypeBase+tc.slug || p.Title == "" {
			t.Errorf("%s = %+v, want %d", tc.slug, p, tc.status)
		}
	}
}
