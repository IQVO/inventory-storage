package usecases_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/relocation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// twoDates is the relocation world with 10 units of SKU-1 in the source bin:
// 3 of the later date on the unit drawn first, 7 of the earlier one.
func twoDates(t *testing.T) (e relocationEnv, later, earlier stock.LotDate) {
	t.Helper()
	e = newRelocationEnv(t)
	later, earlier = lotDate(t, "L2", "2028-01-01"), lotDate(t, "L1", "2027-01-01")
	if err := e.source.RelocateOut(7); err != nil {
		t.Fatal(err)
	}
	e.source.WithLotDate(later)
	second, err := stock.NewStockUnit("su-src-2", "SKU-1", relFrom, 7)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Stock.Save(context.Background(), second.WithLotDate(earlier)); err != nil {
		t.Fatal(err)
	}
	return e, later, earlier
}

// quantityByLotDate is what bin holds per lot and date; two units of one lot
// and date fail the test.
func quantityByLotDate(t *testing.T, e relocationEnv, bin shared.BinId) map[stock.LotDate]int {
	t.Helper()
	units, err := e.Stock.FindByBin(context.Background(), bin)
	if err != nil {
		t.Fatal(err)
	}
	got := map[stock.LotDate]int{}
	for _, u := range units {
		if _, twice := got[u.LotDate()]; twice {
			t.Fatalf("two units of %+v in %s", u.LotDate(), bin)
		}
		got[u.LotDate()] = u.Quantity().Int()
	}
	return got
}

func assertMovedByLotDate(t *testing.T, e relocationEnv, from, to map[stock.LotDate]int) {
	t.Helper()
	if got := quantityByLotDate(t, e, relFrom); !reflect.DeepEqual(got, from) {
		t.Fatalf("source holds %v, want %v", got, from)
	}
	if got := quantityByLotDate(t, e, relTo); !reflect.DeepEqual(got, to) {
		t.Fatalf("destination holds %v, want %v", got, to)
	}
}

func TestRelocateStock_TwoDatesBecomeTwoUnitsAndOneEvent(t *testing.T) {
	e, later, earlier := twoDates(t)
	rel, err := e.uc.Execute(context.Background(), relocateCmd()) // 4 units
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	assertMovedByLotDate(t, e, map[stock.LotDate]int{later: 0, earlier: 6}, map[stock.LotDate]int{later: 3, earlier: 1})
	assertOneStockRelocated(t, e, rel)

	legs := rel.Legs()
	if len(legs) != 2 || legs[0].DestinationStockUnitID != rel.DestinationStockUnitID() || legs[1].DestinationStockUnitID == legs[0].DestinationStockUnitID {
		t.Fatalf("legs %+v of a relocation to %s, want one unit per date, the first named on top", legs, rel.DestinationStockUnitID())
	}
	for i, want := range []stock.LotDate{later, earlier} {
		u, _ := e.Stock.FindByID(context.Background(), legs[i].DestinationStockUnitID)
		if u == nil || !u.LotDate().Equal(want) || u.Quantity() != legs[i].Quantity {
			t.Fatalf("leg %+v went to %+v, want %+v", legs[i], u, want)
		}
	}
}

func TestRelocateStock_OneDateStaysOneUnit(t *testing.T) {
	e, _, earlier := twoDates(t)
	e.source.WithLotDate(earlier)
	rel, err := e.uc.Execute(context.Background(), relocateCmd())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if got := quantityByLotDate(t, e, relTo); !reflect.DeepEqual(got, map[stock.LotDate]int{earlier: 4}) {
		t.Fatalf("destination holds %v, want 4 of one date", got)
	}
	assertOneStockRelocated(t, e, rel)
}

func TestRelocateStock_ARejectedMoveOfTwoDatesCreatesNothing(t *testing.T) {
	cases := map[string]struct {
		setup func(e *relocationEnv)
		want  error
	}{
		"destination full": {func(e *relocationEnv) {
			_ = e.Locations.Save(context.Background(), location.RehydrateBin(relTo, 3, 0, 1))
		}, location.ErrBinFull},
		"no second unit id": {func(e *relocationEnv) { e.uc.Stock = &oneIDStockRepo{StockRepo: e.Stock} }, errFake},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			e, later, earlier := twoDates(t)
			tc.setup(&e)
			if _, err := e.uc.Execute(context.Background(), relocateCmd()); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			assertMovedByLotDate(t, e, map[stock.LotDate]int{later: 3, earlier: 7}, map[stock.LotDate]int{})
			from, _ := e.Locations.FindByID(context.Background(), relFrom)
			to, _ := e.Locations.FindByID(context.Background(), relTo)
			if from.Occupied() != 10 || to.Occupied() != 0 || len(e.Events.Events()) != 0 {
				t.Fatalf("a rejected move left occupancy %d/%d and %d events", from.Occupied(), to.Occupied(), len(e.Events.Events()))
			}
		})
	}
}

// oneIDStockRepo mints one id and then fails.
type oneIDStockRepo struct {
	*memory.StockRepo
	minted bool
}

func (r *oneIDStockRepo) NextID(ctx context.Context) (string, error) {
	if r.minted {
		return "", errFake
	}
	r.minted = true
	return r.StockRepo.NextID(ctx)
}

// pick-face-replenishment closes a request on the one StockRelocated that
// carries its id, so a move of two dates still raises one, with the total, and
// a redelivery raises and moves nothing.
func TestApplyReplenishTask_TwoDatesRaiseOneEventAndARedeliveryNone(t *testing.T) {
	e, later, earlier := twoDates(t)
	uc := &usecases.ApplyReplenishTask{Relocate: e.uc, ProcessedEvents: memory.NewProcessedEventRepo()}
	in := usecases.ReplenishTaskCompletion{
		EventID: "evt-r1", TaskID: "task-r1", TaskType: usecases.ReplenishTaskType,
		SKU: "SKU-1", FromBin: string(relFrom), ToBin: string(relTo), Quantity: intPtr(4), RequestRef: "repl-1",
	}
	for i, want := range []usecases.ReplenishTaskOutcome{usecases.ReplenishApplied, usecases.ReplenishDuplicate} {
		res, err := uc.Execute(context.Background(), in)
		if err != nil || res.Outcome != want {
			t.Fatalf("delivery %d: %q, %v, want %s", i+1, res.Outcome, err, want)
		}
		assertMovedByLotDate(t, e, map[stock.LotDate]int{later: 0, earlier: 6}, map[stock.LotDate]int{later: 3, earlier: 1})
		evs := e.Events.Events()
		if len(evs) != 1 {
			t.Fatalf("delivery %d: %d events, want one", i+1, len(evs))
		}
		moved, ok := evs[0].(shared.StockRelocated)
		if !ok || moved.SourceRef != "repl-1" || moved.Quantity != 4 || moved.Reason != string(relocation.ReasonReplenishment) {
			t.Fatalf("delivery %d: event %+v", i+1, evs[0])
		}
	}
}
