package relocation

import (
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

func lotDate(t *testing.T, lot, expiresOn string) stock.LotDate {
	t.Helper()
	d, err := stock.NewLotDate(lot, expiresOn)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func datedUnit(t *testing.T, id string, qty int, d stock.LotDate) *stock.StockUnit {
	t.Helper()
	return unitAt(t, id, fromCode, qty, 0).WithLotDate(d)
}

// moved is what one destination unit must be.
type moved struct {
	id  string
	qty shared.Quantity
	d   stock.LotDate
}

func assertDestinations(t *testing.T, got []*stock.StockUnit, want []moved) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d destination units, want %d", len(got), len(want))
	}
	for i, w := range want {
		u := got[i]
		if u.ID() != w.id || u.Quantity() != w.qty || !u.LotDate().Equal(w.d) {
			t.Fatalf("destination %d is %s: %d of %+v, want %+v", i, u.ID(), u.Quantity(), u.LotDate(), w)
		}
		if u.BinID() != toCode || u.SiteID() != "WH1" || u.SKU() != "SKU-1" || u.State() != stock.StateAvailable {
			t.Fatalf("destination %d wrong: %+v", i, u)
		}
	}
}

// The destination gets one unit per lot and date, in the order the draw first
// meets them; the draw itself stays in ascending unit id, whatever the dates.
func TestApply_OneDestinationUnitPerLotAndDate(t *testing.T) {
	spec := validSpec()
	spec.Quantity = 13
	r, _ := New(spec)
	from, to := bins(20, 20, 0)
	late, early, otherLot := lotDate(t, "L1", "2028-01-01"), lotDate(t, "L1", "2027-01-01"), lotDate(t, "L2", "2028-01-01")
	units := []*stock.StockUnit{
		datedUnit(t, "su-5", 9, early), datedUnit(t, "su-4", 2, stock.LotDate{}), datedUnit(t, "su-3", 4, late),
		datedUnit(t, "su-2", 2, early), datedUnit(t, "su-1", 3, late), datedUnit(t, "su-35", 1, otherLot),
	}

	out, err := r.Apply(units, from, to, ids("d-1", "d-2", "d-3", "d-4"), at)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	assertDestinations(t, out.Destinations, []moved{{"d-1", 7, late}, {"d-2", 3, early}, {"d-3", 1, otherLot}, {"d-4", 2, stock.LotDate{}}})
	assertLegs(t, r.Legs(), []Leg{
		{StockUnitID: "su-1", Quantity: 3, DestinationStockUnitID: "d-1"},
		{StockUnitID: "su-2", Quantity: 2, DestinationStockUnitID: "d-2"},
		{StockUnitID: "su-3", Quantity: 4, DestinationStockUnitID: "d-1"},
		{StockUnitID: "su-35", Quantity: 1, DestinationStockUnitID: "d-3"},
		{StockUnitID: "su-4", Quantity: 2, DestinationStockUnitID: "d-4"},
		{StockUnitID: "su-5", Quantity: 1, DestinationStockUnitID: "d-2"},
	})
	if r.DestinationStockUnitID() != "d-1" || r.Event().Quantity != 13 {
		t.Fatalf("relocation names %s and announces %d, want the first unit and the total", r.DestinationStockUnitID(), r.Event().Quantity)
	}
	if from.Occupied() != 7 || to.Occupied() != 13 {
		t.Fatalf("occupancy %d -> %d, want 7 -> 13", from.Occupied(), to.Occupied())
	}
}

var errNoID = errors.New("no id")

// The ids are asked for once the draw is known, so an id source that fails, or
// a bin that refuses the move, still leaves everything as it was.
func TestApply_ARejectedMoveOfTwoDatesChangesNothing(t *testing.T) {
	failSecond := func() func() (string, error) {
		calls := 0
		return func() (string, error) {
			if calls++; calls == 2 {
				return "", errNoID
			}
			return "d-1", nil
		}
	}
	cases := []struct {
		name       string
		toCapacity int
		nextID     func() (string, error)
		want       error
	}{
		{"second id fails", 20, failSecond(), errNoID},
		{"second id is blank", 20, ids("d-1", " "), ErrEmptyID},
		{"destination full", 4, ids("d-1", "d-2"), location.ErrBinFull},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := New(validSpec()) // 5 units
			from, to := bins(6, tc.toCapacity, 0)
			a := datedUnit(t, "su-1", 3, lotDate(t, "", "2027-01-01"))
			b := datedUnit(t, "su-2", 3, lotDate(t, "", "2028-01-01"))

			out, err := r.Apply([]*stock.StockUnit{a, b}, from, to, tc.nextID, at)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if len(out.Destinations) != 0 || len(out.Touched) != 0 || len(r.Legs()) != 0 || r.DestinationStockUnitID() != "" {
				t.Fatalf("a rejected move left an outcome: %+v, legs %v", out, r.Legs())
			}
			if a.Quantity() != 3 || b.Quantity() != 3 || from.Occupied() != 6 || to.Occupied() != 0 {
				t.Fatal("a rejected move changed a unit or a bin")
			}
		})
	}
}

func TestApply_AsksForNoIDWhenTheStockDoesNotCoverTheMove(t *testing.T) {
	r, _ := New(validSpec()) // 5 units
	from, to := bins(4, 20, 0)
	never := func() (string, error) { t.Fatal("an id was minted for a rejected move"); return "", nil }
	if _, err := r.Apply([]*stock.StockUnit{unitAt(t, "su-1", fromCode, 4, 0)}, from, to, never, at); !errors.Is(err, stock.ErrInsufficientUsable) {
		t.Fatalf("err = %v, want ErrInsufficientUsable", err)
	}
}

// A relocation stored before legs named their unit has one destination: every
// leg reads as that one. A leg that names its own keeps it.
func TestRehydrate_ALegWithoutADestinationReadsAsTheRelocations(t *testing.T) {
	legs := []Leg{{StockUnitID: "su-1", Quantity: 2}, {StockUnitID: "su-2", Quantity: 3, DestinationStockUnitID: "d-2"}}
	r := Rehydrate(validSpec(), legs, "d-1", at)
	assertLegs(t, r.Legs(), []Leg{
		{StockUnitID: "su-1", Quantity: 2, DestinationStockUnitID: "d-1"},
		{StockUnitID: "su-2", Quantity: 3, DestinationStockUnitID: "d-2"},
	})
	if legs[0].DestinationStockUnitID != "" {
		t.Fatal("Rehydrate changed the caller's legs")
	}
}
