package stock

import (
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

func TestStockUnit_SplitOffUnlocated(t *testing.T) {
	cases := []struct {
		name                    string
		reserved, take          shared.Quantity
		wantMoved, wantReserved shared.Quantity
		wantState               State
	}{
		{"usable only", 0, 3, 0, 0, StateAvailable},
		{"exactly the usable part", 6, 4, 0, 6, StateReserved},
		{"one into reserved", 6, 5, 1, 5, StateReserved},
		{"fully reserved unit", 10, 3, 3, 7, StateReserved},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			u := toteUnitReserved(t, c.reserved)
			lost, moved, err := u.SplitOffUnlocated("u2", c.take)
			if err != nil {
				t.Fatal(err)
			}
			if moved != c.wantMoved || u.Quantity() != 10-c.take || u.Reserved() != c.wantReserved || u.State() != c.wantState {
				t.Fatalf("moved=%d qty=%d reserved=%d state=%s", moved, u.Quantity(), u.Reserved(), u.State())
			}
			assertLostUnit(t, lost, c.take, moved)
		})
	}
}

func toteUnitReserved(t *testing.T, reserved shared.Quantity) *StockUnit {
	t.Helper()
	u, err := NewToteUnit("u1", "SKU-1", "A-1-1", 10, "site-1", "owner-1", "LPN-1")
	if err != nil {
		t.Fatal(err)
	}
	if reserved > 0 {
		if err := u.ReserveFor("owner-1", reserved); err != nil {
			t.Fatal(err)
		}
	}
	return u
}

// assertLostUnit: the split-off unit keeps the identity facts and leaves the
// container.
func assertLostUnit(t *testing.T, lost *StockUnit, qty, reserved shared.Quantity) {
	t.Helper()
	if lost.ID() != "u2" || lost.Quantity() != qty || lost.Reserved() != reserved || lost.State() != StateUnlocated {
		t.Fatalf("lost = %+v", lost)
	}
	if lost.SKU() != "SKU-1" || lost.BinID() != "A-1-1" || lost.SiteID() != "site-1" || lost.OwnerRef() != "owner-1" {
		t.Fatalf("lost unit must keep identity facts: %+v", lost)
	}
	if !lost.IsLoose() || lost.InContainer() || lost.Version() != 1 {
		t.Fatalf("lost unit must be a new loose unit outside the container: %+v", lost)
	}
}

func TestStockUnit_SplitOffUnlocated_AReservedUnitLeftWithoutReservationIsAvailable(t *testing.T) {
	u := RehydrateStockUnit("u1", "SKU-1", "A-1-1", 10, 0, StateReserved, 1)
	if _, _, err := u.SplitOffUnlocated("u2", 1); err != nil {
		t.Fatal(err)
	}
	if u.State() != StateAvailable {
		t.Fatalf("state=%s, want AVAILABLE", u.State())
	}
}

func TestStockUnit_SplitOffUnlocated_Refusals(t *testing.T) {
	loose := func(state State) *StockUnit { return RehydrateStockUnit("u1", "SKU-1", "A-1-1", 10, 0, state, 1) }
	sealed := loose(StateAvailable).WithOwnership("", PackSealedCase)
	cases := []struct {
		name string
		unit *StockUnit
		take shared.Quantity
		want error
	}{
		{"zero", loose(StateAvailable), 0, shared.ErrZeroQuantity},
		{"the whole unit", loose(StateAvailable), 10, ErrUnitNotSplittable},
		{"more than the unit", loose(StateAvailable), 11, ErrUnitNotSplittable},
		{"sealed case", sealed, 1, ErrUnitNotSplittable},
		{"unlocated", loose(StateUnlocated), 1, ErrUnitUnlocated},
		{"held", loose(StateHeld), 1, ErrUnitHeld},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, _, err := c.unit.SplitOffUnlocated("u2", c.take); !errors.Is(err, c.want) {
				t.Fatalf("err=%v, want %v", err, c.want)
			}
			if c.unit.Quantity() != 10 {
				t.Fatalf("a refused split must not change the unit, qty=%d", c.unit.Quantity())
			}
		})
	}
}
