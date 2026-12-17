//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

const orderSKU = "IT-CPO-SKU"

// orderOnTwoUnits seeds units su-<p>-a (bin <P>-BIN-A) and su-<p>-b
// (bin <P>-BIN-B) of one SKU, 10 each, and two reservations of 2 for order
// line 1 of demand: res-<p>-1 on unit b, res-<p>-2 on unit a. The batch
// confirms them in reservation id order, so without a batch-wide order it
// writes b before a.
func orderOnTwoUnits(t *testing.T, f guardFixture, p, demand string, now time.Time) {
	t.Helper()
	ctx := context.Background()
	sku, _ := shared.NewSKU(orderSKU)
	one := 1
	for _, u := range []string{"a", "b"} {
		binID, _ := shared.NewBinId(p + "-BIN-" + u)
		bin, err := location.NewBin(binID, mustQty(t, 100))
		if err != nil {
			t.Fatal(err)
		}
		if err := bin.Occupy(mustQty(t, 10)); err != nil {
			t.Fatal(err)
		}
		if err := postgres.NewLocationRepo(f.pool).Save(ctx, bin); err != nil {
			t.Fatal(err)
		}
		unit, err := stock.NewStockUnit("su-"+p+"-"+u, sku, binID, mustQty(t, 10))
		if err != nil {
			t.Fatal(err)
		}
		if err := unit.Reserve(mustQty(t, 2)); err != nil {
			t.Fatal(err)
		}
		if err := f.stock.Save(ctx, unit); err != nil {
			t.Fatal(err)
		}
	}
	for id, u := range map[string]string{"res-" + p + "-1": "b", "res-" + p + "-2": "a"} {
		binID, _ := shared.NewBinId(p + "-BIN-" + u)
		res, err := reservation.NewForLine(id, sku, mustQty(t, 2), demand, &one,
			[]reservation.Allocation{{StockUnitID: "su-" + p + "-" + u, BinID: binID, Quantity: mustQty(t, 2)}}, now, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.res.Save(ctx, res); err != nil {
			t.Fatal(err)
		}
	}
}

func (f guardFixture) confirmPicks(stockRepo ports.StockRepo, locations ports.LocationRepo, now time.Time) *usecases.ConfirmPicksForOrder {
	events := postgres.NewOutboxPublisher(f.pool, stubEncoder{})
	uow := postgres.NewUnitOfWork(f.pool)
	clock := &fixedClock{t: now}
	return &usecases.ConfirmPicksForOrder{
		Stock: stockRepo, Reservations: f.res, Events: events, Clock: clock,
		Confirm:         &usecases.ConfirmPick{Stock: stockRepo, Locations: locations, Reservations: f.res, Events: events, Clock: clock, UnitOfWork: uow},
		ProcessedEvents: postgres.NewProcessedEventRepo(f.pool), PickProgress: postgres.NewOrderPickProgressRepo(f.pool), UnitOfWork: uow,
	}
}

func pickOfLineOne(eventID, demand string) usecases.PickCompletion {
	one := 1
	return usecases.PickCompletion{EventID: eventID, TaskType: usecases.PickTaskType, OrderRef: demand, LineNo: &one}
}

// One pick completion confirms both reservations of an order line in one
// transaction; their units interleave (the first reservation is on the
// higher unit id). A reservation of another demand draws on both units at
// the same time. The batch writes every stock row in ascending unit id, so
// paused after its first stock save it holds the LOWER row and the other
// request waits for it holding nothing: no 40P01.
func TestPostgres_ConfirmPicksForOrderAndAReservationOfAnotherDemand_DoNotDeadlock(t *testing.T) {
	f := newGuardFixture(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	orderOnTwoUnits(t, f, "cpo", "it-cpo-order", now)
	sku, _ := shared.NewSKU(orderSKU)

	pause := &pauseAfterFirstSave{StockRepo: f.stock, saved: make(chan struct{}), resume: make(chan struct{})}
	confirmed := make(chan error, 1)
	go func() {
		_, err := f.confirmPicks(pause, postgres.NewLocationRepo(f.pool), now).Execute(ctx, pickOfLineOne("evt-cpo-1", "it-cpo-order"))
		confirmed <- err
	}()
	<-pause.saved

	reserved := make(chan error, 1)
	go func() {
		_, err := f.reserveAt(f.stock, now).Execute(ctx, sku, mustQty(t, 12), "it-cpo-other")
		reserved <- err
	}()
	time.Sleep(500 * time.Millisecond)
	close(pause.resume)

	for name, ch := range map[string]chan error{"confirm picks": confirmed, "reserve": reserved} {
		select {
		case err := <-ch:
			if err != nil && !errors.Is(err, usecases.ErrConcurrentModification) {
				t.Fatalf("%s: %v", name, err)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("%s never returned", name)
		}
	}
	f.assertStockMatchesActive(t)
}

type failingBinSave struct {
	ports.LocationRepo
	bin shared.BinId
}

func (r failingBinSave) Save(ctx context.Context, bin *location.Bin) error {
	if bin.ID() == r.bin {
		return errors.New("bin save failed")
	}
	return r.LocationRepo.Save(ctx, bin)
}

// A failure while confirming the second reservation of the batch rolls the
// whole batch back: the first reservation stays ACTIVE, no unit is picked,
// and the event is not claimed, so its redelivery confirms both.
func TestPostgres_ConfirmPicksForOrder_AFailureRollsTheWholeBatchBack(t *testing.T) {
	f := newGuardFixture(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	orderOnTwoUnits(t, f, "cprb", "it-cprb-order", now)
	locations := postgres.NewLocationRepo(f.pool)

	failing := failingBinSave{LocationRepo: locations, bin: "cprb-BIN-a"}
	if _, err := f.confirmPicks(f.stock, failing, now).Execute(ctx, pickOfLineOne("evt-cprb-1", "it-cprb-order")); err == nil {
		t.Fatal("want the bin save error")
	}
	if active := f.count(t, `SELECT count(*) FROM reservations WHERE demand_ref = $1 AND status = 'ACTIVE'`, "it-cprb-order"); active != 2 {
		t.Fatalf("%d ACTIVE reservations after a failed batch, want 2", active)
	}
	if qty := f.count(t, `SELECT COALESCE(SUM(quantity), 0) FROM stock_units WHERE id LIKE 'su-cprb-%'`); qty != 20 {
		t.Fatalf("units hold %d after a failed batch, want 20 (nothing picked)", qty)
	}
	if claimed := f.count(t, `SELECT count(*) FROM processed_events WHERE event_id = $1`, "evt-cprb-1"); claimed != 0 {
		t.Fatal("a failed batch kept its claim")
	}

	result, err := f.confirmPicks(f.stock, locations, now).Execute(ctx, pickOfLineOne("evt-cprb-1", "it-cprb-order"))
	if err != nil || result.Confirmed != 2 {
		t.Fatalf("redelivery: %+v %v, want both confirmed", result, err)
	}
	f.assertStockMatchesActive(t)
}
