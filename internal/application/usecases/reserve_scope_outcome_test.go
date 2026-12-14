package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
)

// The outcome of one reservation scope (ADR 0059): what it writes depends on
// how the decision ended. Stock is read through copyingStock so, as in
// Postgres, only what the scope writes reaches the repo.

type failingNextID struct{ ports.ReservationRepo }

func (failingNextID) NextID(context.Context) (string, error) { return "", errors.New("next id failed") }

// expiredOnUnit reserves 2 of SKU-1 (10 stowed) for "order-scope" and moves
// the clock past its timeout, so the next request of the demand expires it.
func expiredOnUnit(t *testing.T) (env, *usecases.ReserveStock, *reservation.Reservation) {
	t.Helper()
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 10, 10)
	uc := &usecases.ReserveStock{Stock: copyingStock{e.Stock}, Reservations: e.Reservations, Events: e.Events, Clock: e.Clock, Timeout: time.Minute, Guard: memory.NewDemandGuard()}
	first, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 2), "order-scope")
	if err != nil {
		t.Fatal(err)
	}
	e.Clock.Advance(2 * time.Minute)
	return e, uc, first
}

func TestReserveScope_Success_WritesTheExpiryAndTheDraw(t *testing.T) {
	e, uc, first := expiredOnUnit(t)
	if _, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 3), "order-scope"); err != nil {
		t.Fatal(err)
	}
	if first.Status() != reservation.StatusExpired {
		t.Fatalf("first reservation is %s, want EXPIRED", first.Status())
	}
	assertUsable(t, e, "SKU-1", 7)
}

func TestReserveScope_RefusalBeforeTheDraw_WritesOnlyTheExpiry(t *testing.T) {
	e, uc, _ := expiredOnUnit(t)
	if _, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 50), "order-scope"); !errors.Is(err, usecases.ErrInsufficientUsable) {
		t.Fatalf("err = %v, want ErrInsufficientUsable", err)
	}
	assertUsable(t, e, "SKU-1", 10)
}

// A failure after the draw mutated the units (here NextID) writes nothing:
// neither the draw nor the expiry, so the scope rolls back whole.
func TestReserveScope_ErrorAfterTheDraw_WritesNothing(t *testing.T) {
	e, uc, _ := expiredOnUnit(t)
	uc.Reservations = failingNextID{e.Reservations}
	if _, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 3), "order-scope"); err == nil {
		t.Fatal("want the NextID error")
	}
	assertUsable(t, e, "SKU-1", 8)
}

// An expiry that fails midway (its second allocation's unit is gone) writes
// none of its releases.
func TestReserveScope_HalfFailedExpiry_WritesNothing(t *testing.T) {
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 10, 10)
	units, _ := e.Stock.FindBySKU(ctx, mustSKU(t, "SKU-1"))
	unit := units[0]
	if err := unit.Reserve(mustQty(t, 2)); err != nil {
		t.Fatal(err)
	}
	if err := e.Stock.Save(ctx, unit); err != nil {
		t.Fatal(err)
	}
	res, err := reservation.New("res-half", mustSKU(t, "SKU-1"), mustQty(t, 3), "order-half",
		[]reservation.Allocation{{StockUnitID: unit.ID(), Quantity: mustQty(t, 2)}, {StockUnitID: "su-gone", Quantity: mustQty(t, 1)}},
		e.Clock.Now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Reservations.Save(ctx, res); err != nil {
		t.Fatal(err)
	}
	e.Clock.Advance(2 * time.Minute)
	uc := &usecases.ReserveStock{Stock: copyingStock{e.Stock}, Reservations: e.Reservations, Events: e.Events, Clock: e.Clock, Guard: memory.NewDemandGuard()}
	if _, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 1), "order-half"); !errors.Is(err, usecases.ErrStockUnitNotFound) {
		t.Fatalf("err = %v, want ErrStockUnitNotFound", err)
	}
	assertUsable(t, e, "SKU-1", 8)
}
