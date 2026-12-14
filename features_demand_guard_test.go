package main_test

// Step definitions for ADR 0059: two identical reservation requests sent at
// the same moment through the HTTP adapter hold the stock once.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/cucumber/godog"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// copyingStock hands every reader its own copy of a unit, as the Postgres
// repo does, so concurrent requests never share a *StockUnit: whatever one
// request decides stays its own until it saves.
type copyingStock struct{ *memory.StockRepo }

func copyStockUnit(u *stock.StockUnit) *stock.StockUnit {
	if u == nil {
		return nil
	}
	c := stock.RehydrateStockUnitAtSite(u.ID(), u.SKU(), u.BinID(), u.Quantity(), u.Reserved(), u.State(), u.SiteID(), u.Version()).
		WithOwnership(u.OwnerRef(), u.PackState())
	if lpn := u.ContainerLPN(); lpn != "" {
		c = c.WithContainer(lpn)
	}
	return c
}

func copyStockUnits(units []*stock.StockUnit, err error) ([]*stock.StockUnit, error) {
	out := make([]*stock.StockUnit, 0, len(units))
	for _, u := range units {
		out = append(out, copyStockUnit(u))
	}
	return out, err
}

func (s copyingStock) FindByID(ctx context.Context, id string) (*stock.StockUnit, error) {
	u, err := s.StockRepo.FindByID(ctx, id)
	return copyStockUnit(u), err
}

func (s copyingStock) FindBySKU(ctx context.Context, sku shared.SKU) ([]*stock.StockUnit, error) {
	return copyStockUnits(s.StockRepo.FindBySKU(ctx, sku))
}

func (s copyingStock) FindByBin(ctx context.Context, bin shared.BinId) ([]*stock.StockUnit, error) {
	return copyStockUnits(s.StockRepo.FindByBin(ctx, bin))
}

func (s copyingStock) FindBySKUAtSite(ctx context.Context, sku shared.SKU, site shared.SiteID) ([]*stock.StockUnit, error) {
	return copyStockUnits(s.StockRepo.FindBySKUAtSite(ctx, sku, site))
}

// meetingReservations lets the simultaneous-requests step force a meeting:
// once armed for n requests, the first n reads of a demand READ first and
// then wait for each other (at most `patience`) before answering. Without
// the demand lock both requests have read the empty demand before either
// commits, so both reserve and the scenario catches it. With the lock only
// one request can be at the read at a time: the first waits out its
// patience, commits, and the second reads the first one's reservation.
type meetingReservations struct {
	ports.ReservationRepo
	mu       sync.Mutex
	arrived  int
	n        int
	met      chan struct{}
	patience time.Duration
}

func (r *meetingReservations) arm(n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.arrived, r.n, r.met, r.patience = 0, n, make(chan struct{}), 300*time.Millisecond
}

func (r *meetingReservations) FindByDemandRef(ctx context.Context, demandRef string) ([]*reservation.Reservation, error) {
	found, err := r.ReservationRepo.FindByDemandRef(ctx, demandRef)
	r.mu.Lock()
	met, waiting := r.met, r.arrived < r.n
	if waiting {
		r.arrived++
		if r.arrived == r.n {
			close(r.met)
		}
	}
	r.mu.Unlock()
	if waiting {
		select {
		case <-met:
		case <-time.After(r.patience):
		}
	}
	return found, err
}

// sameMomentIDs holds the reservation ids the simultaneous requests got.
type sameMomentIDs struct{ ids []string }

func (w *world) twoIdenticalReservationsAtTheSameMoment(ctx context.Context, qty int, sku, demandRef string) error {
	payload := map[string]any{"sku": sku, "quantity": qty, "demandRef": demandRef}
	w.meeting.arm(2)
	start := make(chan struct{})
	statuses := make([]int, 2)
	bodies := make([][]byte, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range statuses {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			statuses[i], bodies[i], _, errs[i] = w.call(ctx, http.MethodPost, "/reservations", payload)
		}()
	}
	close(start)
	wg.Wait()
	w.sameMoment = &sameMomentIDs{}
	for i := range statuses {
		if errs[i] != nil {
			return errs[i]
		}
		if statuses[i] != http.StatusCreated {
			return fmt.Errorf("request %d answered %d: %s", i, statuses[i], bodies[i])
		}
		var res struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(bodies[i], &res); err != nil {
			return err
		}
		w.sameMoment.ids = append(w.sameMoment.ids, res.ID)
	}
	w.status, w.body = statuses[0], bodies[0]
	return nil
}

func (w *world) bothRequestsGotTheSameReservation() error {
	if w.sameMoment == nil || len(w.sameMoment.ids) != 2 {
		return fmt.Errorf("no simultaneous requests were sent")
	}
	if w.sameMoment.ids[0] != w.sameMoment.ids[1] {
		return fmt.Errorf("the requests got two reservations: %v", w.sameMoment.ids)
	}
	return nil
}

func (w *world) registerDemandGuardSteps(sc *godog.ScenarioContext) {
	sc.Step(`^two identical requests Reserve (\d+) units? of SKU "([^"]*)" for demand "([^"]*)" at the same moment$`, w.twoIdenticalReservationsAtTheSameMoment)
	sc.Step(`^both requests got the same Reservation$`, w.bothRequestsGotTheSameReservation)
}
