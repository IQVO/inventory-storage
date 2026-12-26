package main_test

import (
	"context"
	"fmt"

	"github.com/cucumber/godog"

	inboundhttp "github.com/claudioed/inventory-storage/internal/adapters/inbound/http"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// Steps of the exact-shortfall scenarios in features/cycle_count_edges.feature
// (ADR 0062). The mode is COUNT_SHORTFALL_MODE=exact of cmd/inventory; a
// scenario that does not ask for it runs the default, whole-unit mode.
func (w *world) wireShortfall(s *inboundhttp.Server, reservations *memory.ReservationRepo) {
	s.RunCycleCount.Allocations = reservations
	w.exactShortfall = func() { s.RunCycleCount.ExactShortfall = true }
}

func (w *world) binHoldsLocatedAndUnlocated(ctx context.Context, bin string, located, unlocated int) error {
	units, err := w.stock.FindByBin(ctx, shared.BinId(bin))
	if err != nil {
		return err
	}
	var in, lost int
	for _, u := range units {
		if u.State() == stock.StateUnlocated {
			lost += u.Quantity().Int()
		} else {
			in += u.Quantity().Int()
		}
	}
	if in != located || lost != unlocated {
		return fmt.Errorf("bin %q holds %d located and %d unlocated, want %d and %d", bin, in, lost, located, unlocated)
	}
	return nil
}

func (w *world) registerShortfallSteps(sc *godog.ScenarioContext) {
	sc.Step(`^cycle count shortfalls are booked exactly$`, func() { w.exactShortfall() })
	sc.Step(`^Bin "([^"]*)" holds (\d+) located and (\d+) unlocated eaches$`, w.binHoldsLocatedAndUnlocated)
}
