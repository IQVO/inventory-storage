package main_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/cucumber/godog"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// Steps of features/held_stock.feature (ADR 0052). They read and decide over
// the real REST routes; the held repository is the in-memory one the world
// wires into the server.

type heldListBody struct {
	Items []struct {
		ID       string `json:"id"`
		SKU      string `json:"sku"`
		Quantity int    `json:"quantity"`
		Reason   string `json:"reason"`
	} `json:"items"`
}

func (w *world) listHeld(ctx context.Context, sku string) (heldListBody, error) {
	var list heldListBody
	err := w.getJSON(ctx, "/held-stock?sku="+url.QueryEscape(sku), &list)
	return list, err
}

// theHeldStockOfSKUIs asserts the count and the summed quantity of the units
// still held for sku, all for one reason.
func (w *world) theHeldStockOfSKUIs(ctx context.Context, sku string, units, eaches int, reason string) error {
	list, err := w.listHeld(ctx, sku)
	if err != nil {
		return err
	}
	total := 0
	for _, item := range list.Items {
		if item.Reason != reason {
			continue
		}
		total += item.Quantity
	}
	if len(list.Items) != units || total != eaches {
		return fmt.Errorf("expected %d held unit(s) of %d eaches for %q with reason %q, got %d unit(s) of %d eaches (%+v)",
			units, eaches, sku, reason, len(list.Items), total, list.Items)
	}
	return nil
}

// iDecideForTheHeldUnit decides the one unit still held for sku.
func (w *world) iDecideForTheHeldUnit(ctx context.Context, disposition, sku string) error {
	list, err := w.listHeld(ctx, sku)
	if err != nil {
		return err
	}
	if len(list.Items) != 1 {
		return fmt.Errorf("expected exactly one held unit of %q, got %d", sku, len(list.Items))
	}
	return w.record(ctx, http.MethodPost, "/held-stock/"+url.PathEscape(list.Items[0].ID)+"/dispositions",
		map[string]any{"disposition": disposition})
}

// iDecideForTheSettledHeldUnit tries a second decision on a unit that no longer
// is in the held list: it finds the unit through the repository.
func (w *world) iDecideForTheSettledHeldUnit(ctx context.Context, disposition, sku string) error {
	for _, h := range w.held.All() {
		if h.SKU().String() == sku {
			return w.record(ctx, http.MethodPost, "/held-stock/"+url.PathEscape(h.ID())+"/dispositions",
				map[string]any{"disposition": disposition})
		}
	}
	return errors.New("no held unit of " + sku + " exists")
}

// receivingHoldsLine hands a ReceiptLineHeld (ADR 0058) to the use case the
// consumer calls. The hold id doubles as the CloudEvents id, so repeating a
// step redelivers. The claims live as long as the scenario's world.
func (w *world) receivingHoldsLine(ctx context.Context, qty int, sku, reason, holdID string) error {
	if w.receivingHold == nil {
		w.receivingHold = &usecases.HoldInboundReceiptLine{
			Hold:            &usecases.HoldStock{Held: w.held, Events: w.publisher, Clock: w.clock},
			ProcessedEvents: memory.NewProcessedEventRepo(),
			Staged:          w.staged, Events: w.publisher, Clock: w.clock,
		}
	}
	_, err := w.receivingHold.Execute(ctx, usecases.InboundReceiptHold{
		EventID: "evt-" + holdID, ReceiptID: "rcpt-1", ASNNumber: "ASN-1", LineNo: 1,
		SKU: sku, Quantity: qty, Reason: reason,
	})
	return err
}

func (w *world) registerHeldSteps(sc *godog.ScenarioContext) {
	sc.Step(`^inbound-receiving holds (\d+) Good units? of SKU "([^"]*)" on line 1 for reason "([^"]*)" as hold "([^"]*)"$`, w.receivingHoldsLine)
	sc.Step(`^the held stock of SKU "([^"]*)" is (\d+) units? of (\d+) eaches for reason "([^"]*)"$`, w.theHeldStockOfSKUIs)
	sc.Step(`^the staged stock of SKU "([^"]*)" is (\d+)$`, w.theStagedStockOfSKUIs)
	sc.Step(`^a staged hold shortfall of (\d+) of (\d+) units of SKU "([^"]*)" was reported$`, w.aStagedHoldShortfallWasReported)
	sc.Step(`^I decide (RELEASE|RETURN_TO_VENDOR|SCRAP|REWORK) for the held unit of SKU "([^"]*)"$`, w.iDecideForTheHeldUnit)
	sc.Step(`^I decide (RELEASE|RETURN_TO_VENDOR|SCRAP|REWORK) for the settled held unit of SKU "([^"]*)"$`, w.iDecideForTheSettledHeldUnit)
}

func (w *world) theStagedStockOfSKUIs(ctx context.Context, sku string, want int) error {
	row, err := w.staged.Lock(ctx, shared.SKU(sku), "")
	if err != nil {
		return err
	}
	if row.Quantity() != want {
		return fmt.Errorf("staged stock of %s = %d, want %d", sku, row.Quantity(), want)
	}
	return nil
}

func (w *world) aStagedHoldShortfallWasReported(shortfall, requested int, sku string) error {
	var got []shared.StagedHoldShortfall
	for _, ev := range w.publisher.Events() {
		if s, ok := ev.(shared.StagedHoldShortfall); ok {
			got = append(got, s)
		}
	}
	if len(got) != 1 || got[0].SKU != shared.SKU(sku) || got[0].ShortfallQuantity != shortfall ||
		got[0].RequestedQuantity != requested || got[0].MovedQuantity != requested-shortfall {
		return fmt.Errorf("StagedHoldShortfall events = %+v, want one of %d short of %d for %s", got, shortfall, requested, sku)
	}
	return nil
}
