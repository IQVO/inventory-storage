package main_test

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/cucumber/godog"

	inboundhttp "github.com/claudioed/inventory-storage/internal/adapters/inbound/http"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// Steps of features/count_overage.feature (ADR 0057). They count, list and
// decide over the real REST routes; the overage repository is the in-memory one
// the world wires into the server. The unit of work and the bin-level emitter
// are not wired here (the use case tests and the integration suite cover them).

type overageWorld struct {
	repo *memory.CountOverageRepo
}

// wireOverages gives the server the count-overage use cases over one in-memory
// repository, and the cycle count the repository to record into.
func (w *world) wireOverages(s *inboundhttp.Server) {
	w.overage.repo = memory.NewCountOverageRepo()
	s.RunCycleCount.Overages = w.overage.repo
	s.ListCountOverages = &usecases.ListCountOverages{Overages: w.overage.repo}
	s.ReconcileCountOverage = &usecases.ReconcileCountOverage{
		Overages: w.overage.repo, Stock: w.stock, Locations: w.locations, Events: w.publisher, Clock: w.clock,
	}
}

type overageBody struct {
	ID          string `json:"id"`
	CountID     string `json:"countId"`
	BinID       string `json:"binId"`
	SKU         string `json:"sku"`
	OwnerRef    string `json:"ownerRef"`
	Quantity    int    `json:"quantity"`
	State       string `json:"state"`
	StockUnitID string `json:"stockUnitId"`
}

type overagePageBody struct {
	Items []overageBody `json:"items"`
}

func (w *world) listOverages(ctx context.Context, bin, state string) ([]overageBody, error) {
	path := "/count-overages?binId=" + url.QueryEscape(bin)
	if state != "" {
		path += "&state=" + url.QueryEscape(state)
	}
	var page overagePageBody
	if err := w.getJSON(ctx, path, &page); err != nil {
		return nil, err
	}
	return page.Items, nil
}

// iRunACycleCountWithLines counts bin with a per-SKU breakdown written as
// "SKU-A:3, SKU-B:4".
func (w *world) iRunACycleCountWithLines(ctx context.Context, bin string, counted int, spec string) error {
	var lines []map[string]any
	for _, part := range strings.Split(spec, ",") {
		sku, qty, ok := strings.Cut(strings.TrimSpace(part), ":")
		if !ok {
			return fmt.Errorf("line %q is not SKU:counted", part)
		}
		var n int
		if _, err := fmt.Sscanf(qty, "%d", &n); err != nil {
			return fmt.Errorf("line %q: %w", part, err)
		}
		lines = append(lines, map[string]any{"sku": sku, "counted": n})
	}
	return w.record(ctx, http.MethodPost, "/bins/"+url.PathEscape(bin)+"/cycle-counts",
		map[string]any{"countedQuantity": counted, "lines": lines})
}

func (w *world) theCycleCountRecordedOverages(n int) error {
	var body struct {
		CountID  string        `json:"countId"`
		Overages []overageBody `json:"overages"`
	}
	if err := w.decode(&body); err != nil {
		return err
	}
	if len(body.Overages) != n || (n > 0 && body.CountID == "") {
		return fmt.Errorf("expected %d recorded overage(s) with a count id, got %d (count id %q)", n, len(body.Overages), body.CountID)
	}
	return nil
}

func (w *world) thereAreCountOveragesInBin(ctx context.Context, n int, state, bin string) error {
	items, err := w.listOverages(ctx, bin, state)
	if err != nil {
		return err
	}
	if len(items) != n {
		return fmt.Errorf("expected %d %s count overage(s) in %q, got %d (%+v)", n, state, bin, len(items), items)
	}
	return nil
}

func (w *world) theOverageOfBinIsForSKU(ctx context.Context, state, bin string, qty int, sku string) error {
	items, err := w.listOverages(ctx, bin, state)
	if err != nil {
		return err
	}
	for _, o := range items {
		if o.Quantity == qty && o.SKU == sku {
			return nil
		}
	}
	return fmt.Errorf("no %s count overage of %d %q in %q: %+v", state, qty, sku, bin, items)
}

// iDecideTheOverage decides the first overage of bin in the given state with
// decision (approve|reject), optionally supplying a SKU.
func (w *world) iDecideTheOverage(ctx context.Context, decision, state, bin, sku string) error {
	items, err := w.listOverages(ctx, bin, strings.ToUpper(state))
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return fmt.Errorf("no %s count overage in %q", state, bin)
	}
	payload := map[string]any{"decision": strings.ToUpper(decision), "note": "bdd"}
	if sku != "" {
		payload["sku"] = sku
	}
	return w.record(ctx, http.MethodPost, "/count-overages/"+url.PathEscape(items[0].ID)+"/decisions", payload)
}

func (w *world) theOverageResponseReports(state string, qty int, sku string) error {
	var o overageBody
	if err := w.decode(&o); err != nil {
		return err
	}
	if o.State != state || o.Quantity != qty || o.SKU != sku {
		return fmt.Errorf("expected a %s overage of %d %q, got %+v", state, qty, sku, o)
	}
	if (state == "APPROVED") != (o.StockUnitID != "") {
		return fmt.Errorf("an overage is APPROVED iff it booked a stock unit, got %+v", o)
	}
	return nil
}

func (w *world) registerOverageSteps(sc *godog.ScenarioContext) {
	sc.Step(`^I run a Cycle count on Bin "([^"]*)" with counted quantity (\d+) and lines "([^"]*)"$`, w.iRunACycleCountWithLines)
	sc.Step(`^the Cycle count recorded (\d+) count overages?$`, w.theCycleCountRecordedOverages)
	sc.Step(`^there (?:is|are) (\d+) (OPEN|APPROVED|REJECTED) count overages? in Bin "([^"]*)"$`, w.thereAreCountOveragesInBin)
	sc.Step(`^the (OPEN|APPROVED|REJECTED) count overage in Bin "([^"]*)" is (\d+) eaches of SKU "([^"]*)"$`, w.theOverageOfBinIsForSKU)
	sc.Step(`^I (approve|reject) the (OPEN|APPROVED|REJECTED) count overage in Bin "([^"]*)"$`, func(ctx context.Context, d, st, bin string) error {
		return w.iDecideTheOverage(ctx, d, st, bin, "")
	})
	sc.Step(`^I (approve|reject) the (OPEN|APPROVED|REJECTED) count overage in Bin "([^"]*)" supplying SKU "([^"]*)"$`, w.iDecideTheOverage)
	sc.Step(`^the count overage response is (OPEN|APPROVED|REJECTED) for (\d+) eaches of SKU "([^"]*)"$`, w.theOverageResponseReports)
}
