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
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// interleaved runs `between` once, right after the first FindByDemandRef
// (the request's fast path) has read, so a concurrent commit lands between
// the fast path and the request's own commit. With hide set the fast path
// also sees nothing, as if the other request had not committed yet.
type interleaved struct {
	ports.ReservationRepo
	between func()
	hide    bool
}

func (r *interleaved) FindByDemandRef(ctx context.Context, demandRef string) ([]*reservation.Reservation, error) {
	found, err := r.ReservationRepo.FindByDemandRef(ctx, demandRef)
	if r.between == nil {
		return found, err
	}
	between := r.between
	r.between = nil
	between()
	if r.hide {
		return nil, err
	}
	return found, err
}

func TestReserveFullCases_AnIdenticalRequestCommittedMeanwhile_IsReturned(t *testing.T) {
	w := threeStowed(t)
	cmd := usecases.ReserveFullCasesCommand{SKU: "SKU-1", Cases: 1, DemandRef: "D-race", OwnerRef: "seller-a"}
	var other *reservation.Reservation
	repo := &interleaved{ReservationRepo: w.Reservations}
	repo.between = func() {
		var err error
		if other, err = w.Cases.Execute(ctx, cmd); err != nil {
			t.Fatal(err)
		}
	}
	w.Reserve.Reservations = repo
	w.Reserve.Guard = memory.NewDemandGuard()

	got, err := w.Cases.Execute(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID() != other.ID() {
		t.Fatalf("got %s, want the reservation committed meanwhile %s", got.ID(), other.ID())
	}
	if all, _ := w.Reservations.FindByDemandRef(ctx, "D-race"); len(all) != 1 {
		t.Fatalf("demand holds %d reservations, want 1", len(all))
	}
	if n := reservedEvents(w.env); n != 1 {
		t.Fatalf("StockReserved published %d times, want 1", n)
	}
}

// hiddenReservation commits a 2-unit reservation of "order-edge" at the
// clock's start with a 10 minute timeout, hides it from the next fast path
// and moves the clock to expiresAt+offset.
func hiddenReservation(t *testing.T, offset time.Duration) (env, *usecases.ReserveStock, *reservation.Reservation) {
	t.Helper()
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 10, 10)
	uc := &usecases.ReserveStock{Stock: copyingStock{e.Stock}, Reservations: e.Reservations, Events: e.Events, Clock: e.Clock, Timeout: 10 * time.Minute, Guard: memory.NewDemandGuard()}
	first, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 2), "order-edge")
	if err != nil {
		t.Fatal(err)
	}
	e.Clock.Advance(10*time.Minute + offset)
	uc.Reservations = &interleaved{ReservationRepo: e.Reservations, between: func() {}, hide: true}
	return e, uc, first
}

// At exactly expiresAt a reservation is still live (lazy expiry's rule), so
// the in-scope re-read hands it back.
func TestReserveStock_InScopeReRead_AtExactlyExpiresAt_IsAReplay(t *testing.T) {
	e, uc, first := hiddenReservation(t, 0)
	got, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 2), "order-edge")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID() != first.ID() {
		t.Fatalf("at expiresAt got %s, want the live %s", got.ID(), first.ID())
	}
	assertUsable(t, e, "SKU-1", 8)
}

// One instant past expiresAt it no longer counts: a new reservation is made.
func TestReserveStock_InScopeReRead_PastExpiresAt_IsNotAReplay(t *testing.T) {
	_, uc, first := hiddenReservation(t, time.Nanosecond)
	got, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 2), "order-edge")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID() == first.ID() {
		t.Fatalf("an expired reservation %s was handed back", first.ID())
	}
}

type failingGuard struct{}

func (failingGuard) Lock(context.Context, string) (func(), error) {
	return nil, errors.New("lock refused")
}

func TestReserveStock_DemandLockFailure_WritesNothing(t *testing.T) {
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 10, 10)
	uc := &usecases.ReserveStock{Stock: e.Stock, Reservations: e.Reservations, Events: e.Events, Clock: e.Clock, Guard: failingGuard{}}
	if _, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 2), "order-refused"); err == nil {
		t.Fatal("want the lock error")
	}
	if all, _ := e.Reservations.FindByDemandRef(ctx, "order-refused"); len(all) != 0 {
		t.Fatalf("a refused lock saved %d reservations", len(all))
	}
	if n := reservedEvents(e); n != 0 {
		t.Fatalf("a refused lock published %d StockReserved", n)
	}
}

type stepLog struct{ steps []string }

type loggingGuard struct {
	log   *stepLog
	inner ports.DemandGuard
}

func (g loggingGuard) Lock(ctx context.Context, ref string) (func(), error) {
	g.log.steps = append(g.log.steps, "lock "+ref)
	release, err := g.inner.Lock(ctx, ref)
	return func() { g.log.steps = append(g.log.steps, "release "+ref); release() }, err
}

type loggingStock struct {
	ports.StockRepo
	log *stepLog
}

func (s loggingStock) Save(ctx context.Context, u *stock.StockUnit) error {
	s.log.steps = append(s.log.steps, "save "+u.ID())
	return s.StockRepo.Save(ctx, u)
}

// The demand lock is the first thing the commit scope does and is released
// only after the scope: no stock row is written before it is held.
func TestReserveStock_TakesTheDemandLockBeforeAnyWrite(t *testing.T) {
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 10, 10)
	log := &stepLog{}
	uc := &usecases.ReserveStock{Stock: loggingStock{e.Stock, log}, Reservations: e.Reservations, Events: e.Events, Clock: e.Clock, Guard: loggingGuard{log, memory.NewDemandGuard()}}
	if _, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 2), "order-order"); err != nil {
		t.Fatal(err)
	}
	if len(log.steps) != 3 || log.steps[0] != "lock order-order" || log.steps[2] != "release order-order" {
		t.Fatalf("steps %v, want lock, the stock save, release", log.steps)
	}
}
