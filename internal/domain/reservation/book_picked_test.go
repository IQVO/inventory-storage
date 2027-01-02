package reservation_test

import (
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

func heldOnTwoUnits(t *testing.T) *reservation.Reservation {
	t.Helper()
	res, err := reservation.New("res-1", "SKU-A", 5, "order-1", []reservation.Allocation{
		{StockUnitID: "u-1", BinID: "B-1", Quantity: 3},
		{StockUnitID: "u-2", BinID: "B-1", Quantity: 2},
	}, time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestBookPicked_LeavesTheUnpickedRemainderActive(t *testing.T) {
	res := heldOnTwoUnits(t)
	if err := res.BookPicked("u-1", 3); err != nil {
		t.Fatal(err)
	}
	a := res.Allocations()
	if res.Status() != reservation.StatusActive || res.Quantity() != 2 || len(a) != 1 || a[0].StockUnitID != "u-2" {
		t.Fatalf("status %s quantity %d allocations %+v", res.Status(), res.Quantity(), a)
	}
	if err := res.BookPicked("u-2", 1); err != nil {
		t.Fatal(err)
	}
	if res.Quantity() != 1 || res.Allocations()[0].Quantity != 1 {
		t.Fatalf("quantity %d allocations %+v", res.Quantity(), res.Allocations())
	}
}

func TestBookPicked_TheLastEachConfirms(t *testing.T) {
	res := heldOnTwoUnits(t)
	for unit, n := range map[string]int{"u-1": 3, "u-2": 2} {
		if err := res.BookPicked(unit, shared.Quantity(n)); err != nil {
			t.Fatal(err)
		}
	}
	if res.Status() != reservation.StatusConfirmed || res.Quantity() == 0 || len(res.Allocations()) == 0 {
		t.Fatalf("status %s quantity %d allocations %+v", res.Status(), res.Quantity(), res.Allocations())
	}
}

func TestBookPicked_Refusals(t *testing.T) {
	res := heldOnTwoUnits(t)
	for name, c := range map[string]struct {
		unit string
		n    int
	}{"unknown unit": {"u-9", 1}, "zero": {"u-1", 0}, "more than allocated": {"u-1", 4}} {
		if err := res.BookPicked(c.unit, shared.Quantity(c.n)); !errors.Is(err, reservation.ErrNotAllocated) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if res.Quantity() != 5 {
		t.Fatalf("a refused booking changed the quantity to %d", res.Quantity())
	}
	if err := res.Revoke(); err != nil {
		t.Fatal(err)
	}
	if err := res.BookPicked("u-1", 1); !errors.Is(err, reservation.ErrAlreadyResolved) {
		t.Fatal(err)
	}
}
