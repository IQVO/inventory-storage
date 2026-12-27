package usecases_test

import (
	"reflect"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// A tote's unit is loose stock of the same SKU and owner, but its eaches are in
// the tote: a broken case never adds to it.
func TestBreakCaseDoesNotFillATote(t *testing.T) {
	w := stowed(t)
	tote, err := stock.NewToteUnit("su-tote", "SKU-1", "S1-A-Z-1-1-1-2", 5, "S1", "seller-a", "TOTE-1")
	if err != nil {
		t.Fatal(err)
	}
	// The case's own lot and date: only the tote keeps the two apart.
	tote.WithLotDate(lotDate(t, "L1", "2027-03-01"))
	if err := w.Stock.Save(ctx, tote); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Break.Execute(ctx, "LPN-1", "S1-A-Z-1-1-1-2"); err != nil {
		t.Fatal(err)
	}
	got, _ := w.Stock.FindByID(ctx, "su-tote")
	if got.Quantity() != 5 {
		t.Fatalf("the unit in %s grew from 5 to %d", got.ContainerLPN(), got.Quantity())
	}
	units, _ := w.Stock.FindByBin(ctx, "S1-A-Z-1-1-1-2")
	if len(units) != 2 {
		t.Fatalf("units in the loose bin = %d, want the tote's and the broken case's", len(units))
	}
	for _, u := range units {
		if u.ID() != "su-tote" && (u.InContainer() || u.Quantity() != 12) {
			t.Fatalf("the broken case became %d eaches in container %q, want 12 in none", u.Quantity(), u.ContainerLPN())
		}
	}
}

// breakLoose stows the case and breaks it into the loose bin.
func (w *lotWorld) breakLoose(t *testing.T, lpn string) {
	t.Helper()
	w.stow(t, lpn, lotCaseBin)
	if _, err := w.Break.Execute(ctx, lpn, lotLooseBin); err != nil {
		t.Fatalf("break %s: %v", lpn, err)
	}
}

// looseByLotDate is the quantity in the loose bin per lot and date; it fails
// when two units share one.
func (w *lotWorld) looseByLotDate(t *testing.T) map[stock.LotDate]shared.Quantity {
	t.Helper()
	units, err := w.Stock.FindByBin(ctx, lotLooseBin)
	if err != nil {
		t.Fatal(err)
	}
	got := map[stock.LotDate]shared.Quantity{}
	for _, u := range units {
		if _, twice := got[u.LotDate()]; twice {
			t.Fatalf("two loose units of %+v", u.LotDate())
		}
		got[u.LotDate()] = u.Quantity()
	}
	return got
}

func TestBrokenCasesMergeOnlyWithTheSameLotAndDate(t *testing.T) {
	w := newLotWorld(t)
	w.sealed(t, "LPN-1", "L1", "2027-03-01")
	w.sealed(t, "LPN-2", "L1", "2027-04-01") // another date
	w.sealed(t, "LPN-3", "L2", "2027-03-01") // another lot
	w.sealed(t, "LPN-4", "L1", "2027-03-01") // the first one again
	w.sealed(t, "LPN-5", "", "")
	w.sealed(t, "LPN-6", "", "")
	for _, lpn := range []string{"LPN-1", "LPN-2", "LPN-3", "LPN-4", "LPN-5", "LPN-6"} {
		w.breakLoose(t, lpn)
	}
	want := map[stock.LotDate]shared.Quantity{
		lotDate(t, "L1", "2027-03-01"): 24, lotDate(t, "L1", "2027-04-01"): 12,
		lotDate(t, "L2", "2027-03-01"): 12, {}: 24,
	}
	if got := w.looseByLotDate(t); !reflect.DeepEqual(got, want) {
		t.Fatalf("loose units %+v, want %+v", got, want)
	}
}

func TestBreakTakesTheSealedUnitsLotAndDateBeforeTheContainers(t *testing.T) {
	w := newLotWorld(t)
	w.sealed(t, "LPN-1", "L1", "soon")
	w.stow(t, "LPN-1", lotCaseBin)
	own := lotDate(t, "L9", "2029-09-09")
	w.unitOf(t, "LPN-1").WithLotDate(own)
	w.counted.parts = nil
	w.breakLoose(t, "LPN-1")
	if got := w.looseByLotDate(t); got[own] != 12 || len(got) != 1 {
		t.Fatalf("loose units %+v, want 12 of %+v", got, own)
	}
	if len(w.counted.parts) != 0 {
		t.Fatalf("the container's text was not needed, yet %v was reported", w.counted.parts)
	}
}

func TestBreakOfAnUndatedUnitFallsBackToTheContainer(t *testing.T) {
	const badLot = "L\x011"
	cases := []struct {
		name, lot, expiry string
		want              stock.LotDate
		unusable          []ports.LotDatePart
	}{
		{"both", "L1", "2027-03-01", lotDate(t, "L1", "2027-03-01"), nil},
		{"bad date", "L1", "soon", lotDate(t, "L1", ""), []ports.LotDatePart{ports.LotDatePartExpiry}},
		{"bad lot", badLot, "2027-03-01", lotDate(t, "", "2027-03-01"), []ports.LotDatePart{ports.LotDatePartLot}},
		{"both bad", badLot, "soon", stock.LotDate{}, []ports.LotDatePart{ports.LotDatePartLot, ports.LotDatePartExpiry}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newLotWorld(t)
			w.sealed(t, "LPN-1", tc.lot, tc.expiry)
			w.stow(t, "LPN-1", lotCaseBin)
			w.unitOf(t, "LPN-1").WithLotDate(stock.LotDate{})
			w.counted.parts = nil
			w.breakLoose(t, "LPN-1")
			if got := w.looseByLotDate(t); got[tc.want] != 12 || len(got) != 1 {
				t.Fatalf("loose units %+v, want 12 of %+v", got, tc.want)
			}
			if !reflect.DeepEqual(w.counted.parts, tc.unusable) {
				t.Fatalf("counted %v, want %v", w.counted.parts, tc.unusable)
			}
		})
	}
}
