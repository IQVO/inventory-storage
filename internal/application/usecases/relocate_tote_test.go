package usecases_test

import (
	"context"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// onlyATote is the relocation world with its 10 units of SKU-1, of lot L1, in a
// tote and nothing loose beside it.
func onlyATote(t *testing.T) relocationEnv {
	t.Helper()
	e := newRelocationEnv(t)
	tote, err := stock.NewToteUnit("su-src", "SKU-1", relFrom, 10, "WH1", "", "TOTE-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Stock.Save(context.Background(), tote.WithLotDate(lotDate(t, "L1", "2027-01-01"))); err != nil {
		t.Fatal(err)
	}
	return e
}

// assertMovedFromTheTote: 4 of the 10 left the tote, stand loose in the
// destination with their lot and date, and one StockRelocated says so.
func assertMovedFromTheTote(t *testing.T, e relocationEnv) {
	t.Helper()
	d := lotDate(t, "L1", "2027-01-01")
	assertMovedByLotDate(t, e, map[stock.LotDate]int{d: 6}, map[stock.LotDate]int{d: 4})
	moved, err := e.Stock.FindByBin(context.Background(), relTo)
	if err != nil || len(moved) != 1 || moved[0].InContainer() {
		t.Fatalf("destination holds %+v, %v, want one unit in no container", moved, err)
	}
	from, _ := e.Locations.FindByID(context.Background(), relFrom)
	to, _ := e.Locations.FindByID(context.Background(), relTo)
	if from.Occupied() != 6 || to.Occupied() != 4 || countEvents(e.env, "StockRelocated") != 1 {
		t.Fatalf("occupancy %d/%d and %d events, want 6/4 and one", from.Occupied(), to.Occupied(), countEvents(e.env, "StockRelocated"))
	}
}

// The worker has already moved the eaches when a task completes, so the ledger
// follows even when all of the source bin's stock is in a tote.
func TestApplyReplenishTask_StockOnlyInAToteIsApplied(t *testing.T) {
	e := onlyATote(t)
	uc := &usecases.ApplyReplenishTask{Relocate: e.uc, ProcessedEvents: memory.NewProcessedEventRepo()}
	res, err := uc.Execute(context.Background(), usecases.ReplenishTaskCompletion{
		EventID: "evt-1", TaskID: "task-1", TaskType: usecases.ReplenishTaskType,
		SKU: "SKU-1", FromBin: string(relFrom), ToBin: string(relTo), Quantity: intPtr(4), RequestRef: "repl-1",
	})
	if err != nil || res.Outcome != usecases.ReplenishApplied {
		t.Fatalf("outcome %q, %v, want it applied", res.Outcome, err)
	}
	assertMovedFromTheTote(t, e)
}

func TestApplyRelocationTask_StockOnlyInAToteIsApplied(t *testing.T) {
	e := onlyATote(t)
	uc := &usecases.ApplyRelocationTask{Relocate: e.uc, ProcessedEvents: memory.NewProcessedEventRepo()}
	res, err := uc.Execute(context.Background(), usecases.RelocationTaskCompletion{
		EventID: "evt-1", TaskID: "task-1", TaskType: usecases.RelocateTaskType,
		SKU: "SKU-1", FromBin: string(relFrom), ToBin: string(relTo), Quantity: intPtr(4), RelocationRef: "plan-1/move-1",
	})
	if err != nil || res.Outcome != usecases.RelocationApplied {
		t.Fatalf("outcome %q, %v, want it applied", res.Outcome, err)
	}
	assertMovedFromTheTote(t, e)
}
