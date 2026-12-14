package usecases_test

import (
	"context"
	"sync"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// copyingStock hands every reader its own copy of a unit, as a database
// does, so two concurrent requests decide on separate values and only their
// saves meet in the repo.
type copyingStock struct{ *memory.StockRepo }

func copyUnit(u *stock.StockUnit) *stock.StockUnit {
	return stock.RehydrateStockUnit(u.ID(), u.SKU(), u.BinID(), u.Quantity(), u.Reserved(), u.State(), u.Version())
}

func (s copyingStock) FindBySKU(ctx context.Context, sku shared.SKU) ([]*stock.StockUnit, error) {
	units, err := s.StockRepo.FindBySKU(ctx, sku)
	out := make([]*stock.StockUnit, 0, len(units))
	for _, u := range units {
		out = append(out, copyUnit(u))
	}
	return out, err
}

func (s copyingStock) FindByID(ctx context.Context, id string) (*stock.StockUnit, error) {
	u, err := s.StockRepo.FindByID(ctx, id)
	if u == nil || err != nil {
		return u, err
	}
	return copyUnit(u), nil
}

// racingGuard makes the first `racers` requests wait for each other at the
// demand lock, so they all arrive there at the same moment, then delegates.
type racingGuard struct {
	ports.DemandGuard
	mu      sync.Mutex
	arrived int
	racers  int
	gate    chan struct{}
}

func newRacingGuard(inner ports.DemandGuard, racers int) *racingGuard {
	return &racingGuard{DemandGuard: inner, racers: racers, gate: make(chan struct{})}
}

func (g *racingGuard) Lock(ctx context.Context, demandRef string) (func(), error) {
	g.mu.Lock()
	g.arrived++
	first := g.arrived <= g.racers
	if g.arrived == g.racers {
		close(g.gate)
	}
	g.mu.Unlock()
	if first {
		<-g.gate
	}
	return g.DemandGuard.Lock(ctx, demandRef)
}

func raceReserve(t *testing.T, guard ports.DemandGuard, reqs []usecases.ReserveRequest) (env, []*reservation.Reservation) {
	t.Helper()
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 10, 10)
	stowUnit(t, e, "SKU-2", "A-1-2", 10, 10)
	uc := &usecases.ReserveStock{
		Stock: copyingStock{e.Stock}, Reservations: e.Reservations,
		Events: e.Events, Clock: e.Clock, Guard: newRacingGuard(guard, len(reqs)),
	}
	got := make([]*reservation.Reservation, len(reqs))
	errs := make([]error, len(reqs))
	var wg sync.WaitGroup
	for i, req := range reqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got[i], errs[i] = uc.ExecuteFor(context.Background(), req)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	return e, got
}

func reservedEvents(e env) int {
	n := 0
	for _, ev := range e.Events.Events() {
		if _, ok := ev.(shared.StockReserved); ok {
			n++
		}
	}
	return n
}

// Two identical first attempts at the same moment both pass the fast-path
// check; the demand lock and the re-read inside the commit scope make the
// later one the replay of the earlier: one reservation, one decrement, one
// StockReserved.
func TestReserveStock_TwoIdenticalRequestsAtTheSameMoment_HoldTheStockOnce(t *testing.T) {
	req := usecases.ReserveRequest{SKU: mustSKU(t, "SKU-1"), Quantity: mustQty(t, 2), DemandRef: "order-race"}
	e, got := raceReserve(t, memory.NewDemandGuard(), []usecases.ReserveRequest{req, req})

	if got[0].ID() != got[1].ID() {
		t.Fatalf("two reservations %s and %s for one request", got[0].ID(), got[1].ID())
	}
	all, _ := e.Reservations.FindByDemandRef(context.Background(), "order-race")
	if len(all) != 1 {
		t.Fatalf("demand holds %d reservations, want 1", len(all))
	}
	assertUsable(t, e, "SKU-1", 8)
	if n := reservedEvents(e); n != 1 {
		t.Fatalf("StockReserved published %d times, want 1", n)
	}
}

// The guard serialises a demand, it does not merge it: two different lines
// of one demand racing each other still both reserve.
func TestReserveStock_TwoLinesOfOneDemandAtTheSameMoment_BothReserve(t *testing.T) {
	one, two := 1, 2
	reqs := []usecases.ReserveRequest{
		{SKU: mustSKU(t, "SKU-1"), Quantity: mustQty(t, 2), DemandRef: "order-race-lines", LineNo: &one},
		{SKU: mustSKU(t, "SKU-2"), Quantity: mustQty(t, 3), DemandRef: "order-race-lines", LineNo: &two},
	}
	e, got := raceReserve(t, memory.NewDemandGuard(), reqs)

	if got[0].ID() == got[1].ID() {
		t.Fatalf("line 2 was handed line 1's reservation %s", got[0].ID())
	}
	assertUsable(t, e, "SKU-1", 8)
	assertUsable(t, e, "SKU-2", 7)
	if n := reservedEvents(e); n != 2 {
		t.Fatalf("StockReserved published %d times, want 2", n)
	}
}
