package usecases_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// Two identical full-case requests arriving at the demand lock together
// reserve one case: the later one reads the earlier one's reservation under
// the lock and returns it.
func TestReserveFullCases_TwoIdenticalRequestsAtTheSameMoment_ReserveOneCase(t *testing.T) {
	w := threeStowed(t)
	cmd := usecases.ReserveFullCasesCommand{SKU: "SKU-1", Cases: 1, DemandRef: "D-race", OwnerRef: "seller-a"}
	w.Reserve.Guard = newRacingGuard(memory.NewDemandGuard(), 2)

	got := make([]*reservation.Reservation, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range got {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got[i], errs[i] = w.Cases.Execute(ctx, cmd)
		}()
	}
	wg.Wait()
	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("errors %v", errs)
	}
	if got[0].ID() != got[1].ID() {
		t.Fatalf("two reservations %s and %s for one request", got[0].ID(), got[1].ID())
	}
	if all, _ := w.Reservations.FindByDemandRef(ctx, "D-race"); len(all) != 1 {
		t.Fatalf("demand holds %d reservations, want 1", len(all))
	}
	if n := reservedEvents(w.env); n != 1 {
		t.Fatalf("StockReserved published %d times, want 1", n)
	}
}

// edgeReservation commits a 2-unit reservation of "order-edge" at the
// clock's start with a 10 minute timeout and moves the clock to
// expiresAt+offset.
func edgeReservation(t *testing.T, offset time.Duration) (env, *usecases.ReserveStock, *reservation.Reservation) {
	t.Helper()
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 10, 10)
	uc := &usecases.ReserveStock{Stock: e.Stock, Reservations: e.Reservations, Events: e.Events, Clock: e.Clock, Timeout: 10 * time.Minute, Guard: memory.NewDemandGuard()}
	first, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 2), "order-edge")
	if err != nil {
		t.Fatal(err)
	}
	e.Clock.Advance(10*time.Minute + offset)
	return e, uc, first
}

// At exactly expiresAt a reservation is still live (lazy expiry's rule), so
// the read under the lock hands it back.
func TestReserveStock_UnderTheLock_AtExactlyExpiresAt_IsAReplay(t *testing.T) {
	e, uc, first := edgeReservation(t, 0)
	got, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 2), "order-edge")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID() != first.ID() {
		t.Fatalf("at expiresAt got %s, want the live %s", got.ID(), first.ID())
	}
	assertUsable(t, e, "SKU-1", 8)
}

// One instant past expiresAt it is expired under the lock and a new
// reservation is made in the same scope.
func TestReserveStock_UnderTheLock_PastExpiresAt_ExpiresAndReservesAgain(t *testing.T) {
	e, uc, first := edgeReservation(t, time.Nanosecond)
	got, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 2), "order-edge")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID() == first.ID() {
		t.Fatalf("an expired reservation %s was handed back", first.ID())
	}
	if first.Status() != reservation.StatusExpired {
		t.Fatalf("first reservation is %s, want EXPIRED", first.Status())
	}
	assertUsable(t, e, "SKU-1", 8)
}

// A refusal decided under the lock (not enough stock) keeps the lazy expiry
// the request made: the expired reservation's stock is back in usable.
func TestReserveStock_RefusalUnderTheLock_KeepsTheLazyExpiry(t *testing.T) {
	e, uc, first := edgeReservation(t, time.Nanosecond)
	if _, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 20), "order-edge"); !errors.Is(err, usecases.ErrInsufficientUsable) {
		t.Fatalf("err = %v, want ErrInsufficientUsable", err)
	}
	if first.Status() != reservation.StatusExpired {
		t.Fatalf("first reservation is %s, want EXPIRED", first.Status())
	}
	assertUsable(t, e, "SKU-1", 10)
}

type failingGuard struct{}

func (failingGuard) Lock(context.Context, string) (func(), error) {
	return nil, errors.New("lock refused")
}

func TestReserveStock_DemandLockFailure_ReadsAndWritesNothing(t *testing.T) {
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 10, 10)
	log := &stepLog{}
	uc := &usecases.ReserveStock{Stock: e.Stock, Reservations: loggingReservations{e.Reservations, log}, Events: e.Events, Clock: e.Clock, Guard: failingGuard{}}
	if _, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 2), "order-refused"); err == nil {
		t.Fatal("want the lock error")
	}
	if len(log.steps) != 0 {
		t.Fatalf("a refused lock still did %v", log.steps)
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

type loggingReservations struct {
	ports.ReservationRepo
	log *stepLog
}

func (r loggingReservations) FindByDemandRef(ctx context.Context, ref string) ([]*reservation.Reservation, error) {
	r.log.steps = append(r.log.steps, "read "+ref)
	return r.ReservationRepo.FindByDemandRef(ctx, ref)
}

// The demand lock is the first step of the request, before the replay read
// and before the lazy expiry's stock save, and is released only at the end:
// no row of the demand is read for a decision or written before it is held.
func TestReserveStock_TakesTheDemandLockBeforeTheReadAndTheLazyExpiry(t *testing.T) {
	e, uc, _ := edgeReservation(t, time.Nanosecond)
	log := &stepLog{}
	unit := "su-1"
	if units, _ := e.Stock.FindBySKU(ctx, mustSKU(t, "SKU-1")); len(units) == 1 {
		unit = units[0].ID()
	}
	uc.Stock = loggingStock{e.Stock, log}
	uc.Reservations = loggingReservations{e.Reservations, log}
	uc.Guard = loggingGuard{log, memory.NewDemandGuard()}
	if _, err := uc.Execute(ctx, mustSKU(t, "SKU-1"), mustQty(t, 2), "order-edge"); err != nil {
		t.Fatal(err)
	}
	want := []string{"lock order-edge", "read order-edge", "save " + unit, "save " + unit, "release order-edge"}
	if len(log.steps) != len(want) {
		t.Fatalf("steps %v, want %v", log.steps, want)
	}
	for i := range want {
		if log.steps[i] != want[i] {
			t.Fatalf("steps %v, want %v", log.steps, want)
		}
	}
}
