package main_test

import (
	"context"
	"fmt"
	"strings"

	"github.com/cucumber/godog"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// Steps of features/bin_level_resync.feature (ADR 0056): ResyncBinLevels over
// the scenario's in-memory stock, with one level ledger per scenario so a
// second run continues the version series.
type resyncState struct {
	ledger *memory.BinLevelLedger
	last   usecases.ResyncResult
}

func (w *world) resyncBinLevels(ctx context.Context, site string) error {
	if w.resync.ledger == nil {
		w.resync.ledger = memory.NewBinLevelLedger(w.stock)
	}
	uc := &usecases.ResyncBinLevels{
		Pairs: w.resync.ledger, Locations: w.locations,
		Levels: &usecases.BinLevelEmitter{Ledger: w.resync.ledger, Locations: w.locations, Events: w.publisher, Clock: w.clock},
	}
	res, err := uc.Execute(ctx, usecases.ResyncBinLevelsCommand{Site: shared.SiteID(site)})
	w.resync.last = res
	return err
}

func (w *world) theBinLevelsAreResynced(ctx context.Context) error {
	return w.resyncBinLevels(ctx, "")
}

func (w *world) theResyncEmitted(n int) error {
	if w.resync.last.Emitted != n {
		return fmt.Errorf("expected the resync to emit %d levels, got %+v", n, w.resync.last)
	}
	return nil
}

func (w *world) theBinStockLevelVersionsAre(want string) error {
	var got []string
	for _, e := range w.eventsNamed("BinStockLevelChanged") {
		if ev, ok := e.(shared.BinStockLevelChanged); ok {
			got = append(got, fmt.Sprint(ev.Version))
		}
	}
	if strings.Join(got, ",") != want {
		return fmt.Errorf("expected BinStockLevelChanged versions %q, got %q", want, strings.Join(got, ","))
	}
	return nil
}

func (w *world) registerResyncSteps(sc *godog.ScenarioContext) {
	sc.Step(`^the bin levels are resynced$`, w.theBinLevelsAreResynced)
	sc.Step(`^the bin levels of site "([^"]*)" are resynced$`, w.resyncBinLevels)
	sc.Step(`^the resync emitted (\d+) levels?$`, w.theResyncEmitted)
	sc.Step(`^the BinStockLevelChanged versions published are "([^"]*)"$`, w.theBinStockLevelVersionsAre)
}
