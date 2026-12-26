package usecases_test

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

func exactCount(e env) *usecases.RunCycleCount {
	return &usecases.RunCycleCount{Stock: e.Stock, Events: e.Events, Clock: e.Clock, ExactShortfall: true, Allocations: e.Reservations}
}

func count(t *testing.T, uc *usecases.RunCycleCount, bin string, qty int) {
	t.Helper()
	if _, err := uc.Execute(context.Background(), mustBinID(t, bin), mustQty(t, qty)); err != nil {
		t.Fatalf("cycle count: %v", err)
	}
}

func reserveForShortfall(t *testing.T, e env, qty int, demand string) *reservation.Reservation {
	t.Helper()
	uc := &usecases.ReserveStock{Stock: e.Stock, Reservations: e.Reservations, Events: e.Events, Clock: e.Clock}
	res, err := uc.Execute(context.Background(), mustSKU(t, "SKU-1"), mustQty(t, qty), demand)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	return res
}

// binTotals sums on-hand and reserved eaches of the located and lost units.
func binTotals(t *testing.T, e env, bin string) (located, locatedReserved, lost, lostReserved int) {
	t.Helper()
	for _, u := range mustUnitsForBin(t, e, bin) {
		if u.State() == stock.StateUnlocated {
			lost += u.Quantity().Int()
			lostReserved += u.Reserved().Int()
			continue
		}
		located += u.Quantity().Int()
		locatedReserved += u.Reserved().Int()
	}
	return
}

func unlocatedEvents(e env) []shared.ItemUnlocated {
	var out []shared.ItemUnlocated
	for _, ev := range e.Events.Events() {
		if u, ok := ev.(shared.ItemUnlocated); ok {
			out = append(out, u)
		}
	}
	return out
}

func TestExactShortfall_RemovesOnlyTheMissingQuantity(t *testing.T) {
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 100, 50)
	original := mustUnitsForBin(t, e, "A-1-1")[0].ID()

	count(t, exactCount(e), "A-1-1", 49)

	if located, _, lost, _ := binTotals(t, e, "A-1-1"); located != 49 || lost != 1 {
		t.Fatalf("located=%d lost=%d, want 49 and 1", located, lost)
	}
	got := unlocatedEvents(e)
	if len(got) != 1 || got[0].Quantity.Int() != 1 || got[0].StockUnitID == original {
		t.Fatalf("ItemUnlocated = %+v, want 1 each on the split-off unit", got)
	}
}

func TestExactShortfall_TakesUsableStockBeforeAnyReservation(t *testing.T) {
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 100, 10)
	res := reserveForShortfall(t, e, 10, "order-1")
	stowUnit(t, e, "SKU-1", "A-1-1", 100, 10)

	count(t, exactCount(e), "A-1-1", 17)

	located, reserved, lost, lostReserved := binTotals(t, e, "A-1-1")
	if located != 17 || reserved != 10 || lost != 3 || lostReserved != 0 {
		t.Fatalf("located=%d reserved=%d lost=%d lostReserved=%d, want 17 10 3 0", located, reserved, lost, lostReserved)
	}
	if len(res.Allocations()) != 1 {
		t.Fatalf("an untouched reservation must keep its allocation, got %+v", res.Allocations())
	}
}

func TestExactShortfall_MovesTheNewestReservationWithTheLostEaches(t *testing.T) {
	ctx := context.Background()
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 100, 10)
	older := reserveForShortfall(t, e, 6, "order-1")
	e.Clock.Advance(1)
	newer := reserveForShortfall(t, e, 2, "order-2")

	// 2 usable + 3 of the reserved 8 are missing: all of the newer
	// reservation and 1 each of the older one.
	count(t, exactCount(e), "A-1-1", 5)

	located, reserved, lost, lostReserved := binTotals(t, e, "A-1-1")
	if located != 5 || reserved != 5 || lost != 5 || lostReserved != 3 {
		t.Fatalf("located=%d reserved=%d lost=%d lostReserved=%d, want 5 5 5 3", located, reserved, lost, lostReserved)
	}
	if a := newer.Allocations(); len(a) != 1 || a[0].Quantity.Int() != 2 {
		t.Fatalf("newer allocations = %+v, want 2 on the lost unit", a)
	}
	if a := older.Allocations(); len(a) != 2 || a[0].Quantity.Int() != 5 || a[1].Quantity.Int() != 1 || a[1].StockUnitID != newer.Allocations()[0].StockUnitID {
		t.Fatalf("older allocations = %+v, want 5 located and 1 lost", a)
	}

	// Both reservations still resolve.
	revoke := &usecases.RevokeReservation{Stock: e.Stock, Reservations: e.Reservations, Events: e.Events, Clock: e.Clock}
	for _, id := range []string{older.ID(), newer.ID()} {
		if err := revoke.Execute(ctx, id); err != nil {
			t.Fatalf("revoke %s: %v", id, err)
		}
	}
	if _, reserved, _, lostReserved := binTotals(t, e, "A-1-1"); reserved != 0 || lostReserved != 0 {
		t.Fatalf("reserved=%d lostReserved=%d after revoke, want 0", reserved, lostReserved)
	}
}

func TestExactShortfall_AWholeUnitIsMarkedNotSplit(t *testing.T) {
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 100, 4)
	stowUnit(t, e, "SKU-1", "A-1-1", 100, 4)

	count(t, exactCount(e), "A-1-1", 2)

	units := mustUnitsForBin(t, e, "A-1-1")
	if len(units) != 3 {
		t.Fatalf("expected one whole unit lost and one split (3 units), got %d", len(units))
	}
	if located, _, lost, _ := binTotals(t, e, "A-1-1"); located != 2 || lost != 6 {
		t.Fatalf("located=%d lost=%d, want 2 and 6", located, lost)
	}
}

func TestExactShortfall_FailsWhenNoReservationExplainsTheReservedStock(t *testing.T) {
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 100, 10)
	unit := mustUnitsForBin(t, e, "A-1-1")[0]
	if err := unit.Reserve(mustQty(t, 10)); err != nil {
		t.Fatal(err)
	}

	_, err := exactCount(e).Execute(context.Background(), mustBinID(t, "A-1-1"), mustQty(t, 9))
	if err == nil {
		t.Fatal("expected the count to fail rather than leave reserved stock without a reservation")
	}
}

func TestExactShortfall_PropagatesSaveFailures(t *testing.T) {
	e := newEnv()
	stowUnit(t, e, "SKU-1", "A-1-1", 100, 10)
	reserveForShortfall(t, e, 10, "order-1")
	uc := exactCount(e)
	uc.Allocations = failingReassigner{AllocationReassigner: e.Reservations}

	_, err := uc.Execute(context.Background(), mustBinID(t, "A-1-1"), mustQty(t, 9))
	if !errors.Is(err, errFake) {
		t.Fatalf("expected errFake, got %v", err)
	}
}

type failingReassigner struct{ ports.AllocationReassigner }

func (failingReassigner) SaveAllocations(context.Context, *reservation.Reservation) error {
	return errFake
}
