package usecases_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/container"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

const (
	lotCaseBin  = shared.BinId("S1-A-Z-1-1-1-1")
	lotLooseBin = shared.BinId("S1-A-Z-1-1-1-2")
	lotCaseBin2 = shared.BinId("S1-A-Z-1-1-2-1")
)

type unusableParts struct{ parts []ports.LotDatePart }

func (m *unusableParts) ContainerLotDateUnusable(_ context.Context, part ports.LotDatePart) {
	m.parts = append(m.parts, part)
}

// lotWorld is the container world with a log and a counter for label text that
// stock cannot take.
type lotWorld struct {
	*cw
	log     *bytes.Buffer
	counted *unusableParts
}

func newLotWorld(t *testing.T) *lotWorld {
	t.Helper()
	w := &lotWorld{cw: newCW(), log: &bytes.Buffer{}, counted: &unusableParts{}}
	report := &usecases.UnusableLotDates{Logger: slog.New(slog.NewTextHandler(w.log, nil)), Metrics: w.counted}
	w.Stow.LotDates, w.Break.LotDates = report, report
	w.bin(t, lotCaseBin.String(), "S1", 100, container.HandlingCase)
	w.bin(t, lotCaseBin2.String(), "S1", 100, container.HandlingCase)
	w.bin(t, lotLooseBin.String(), "S1", 100, container.HandlingEach)
	return w
}

// sealed puts a sealed case of 12 of SKU-1 with this label text on the dock.
func (w *lotWorld) sealed(t *testing.T, lpn, lot, expiry string) {
	t.Helper()
	c, err := container.Register(container.RegisterSpec{
		LPN: lpn, SKU: "SKU-1", GTIN: caseGTIN, UnitsPerPack: 12, Quantity: 12,
		OwnerRef: "seller-a", Lot: lot, Expiry: expiry, ReceiptID: "R-1", LineNo: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if added, err := w.Containers.Add(ctx, c); err != nil || !added {
		t.Fatalf("add %s: %v %v", lpn, added, err)
	}
}

func (w *lotWorld) stow(t *testing.T, lpn string, bin shared.BinId) {
	t.Helper()
	if _, err := w.Stow.Execute(ctx, lpn, bin); err != nil {
		t.Fatalf("stow %s: %v", lpn, err)
	}
}

func (w *lotWorld) unitOf(t *testing.T, lpn string) *stock.StockUnit {
	t.Helper()
	u, err := w.Stock.FindByID(ctx, w.containerOf(t, lpn).StockUnitID())
	if err != nil || u == nil {
		t.Fatalf("unit of %s: %v %v", lpn, u, err)
	}
	return u
}

func lotDate(t *testing.T, lot, expiresOn string) stock.LotDate {
	t.Helper()
	d, err := stock.NewLotDate(lot, expiresOn)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// Lot and expiry are read separately, and text stock cannot take never refuses
// the stow: the good part is kept, the bad one is warned about and counted.
func TestFirstStowGivesTheUnitTheLotAndDateOfItsContainer(t *testing.T) {
	const badLot = "L\x011"
	cases := []struct {
		name, lot, expiry string
		want              stock.LotDate
		unusable          []ports.LotDatePart
	}{
		{"both", "L1", "2027-03-01", lotDate(t, "L1", "2027-03-01"), nil},
		{"lot only", "L1", "", lotDate(t, "L1", ""), nil},
		{"date only", "", "2027-03-01", lotDate(t, "", "2027-03-01"), nil},
		{"day 00", "L1", "2027-02-00", lotDate(t, "L1", "2027-02-28"), nil},
		{"neither", "", "", stock.LotDate{}, nil},
		{"bad date", "L1", "MAR 2027", lotDate(t, "L1", ""), []ports.LotDatePart{ports.LotDatePartExpiry}},
		{"bad lot", badLot, "2027-03-01", lotDate(t, "", "2027-03-01"), []ports.LotDatePart{ports.LotDatePartLot}},
		{"both bad", badLot, "soon", stock.LotDate{}, []ports.LotDatePart{ports.LotDatePartLot, ports.LotDatePartExpiry}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newLotWorld(t)
			w.sealed(t, "LPN-1", tc.lot, tc.expiry)
			w.stow(t, "LPN-1", lotCaseBin)
			if got := w.unitOf(t, "LPN-1").LotDate(); !got.Equal(tc.want) {
				t.Fatalf("unit lot date %+v, want %+v", got, tc.want)
			}
			if !reflect.DeepEqual(w.counted.parts, tc.unusable) {
				t.Fatalf("counted %v, want %v", w.counted.parts, tc.unusable)
			}
			if warned := strings.Count(w.log.String(), "level=WARN"); warned != len(tc.unusable) {
				t.Fatalf("%d warnings, want %d: %s", warned, len(tc.unusable), w.log)
			}
			for _, part := range tc.unusable {
				if !strings.Contains(w.log.String(), "lpn=LPN-1 part="+string(part)) {
					t.Fatalf("no warning names LPN-1 and %s: %s", part, w.log)
				}
			}
		})
	}
}

func TestUnusableLabelTextIsNotReportedWhenTheStowFails(t *testing.T) {
	w := newLotWorld(t)
	w.sealed(t, "LPN-1", "L1", "soon")
	small := location.RehydrateBinAtSite("S1-A-Z-1-1-3-1", 6, 0, "S1", 1)
	if err := w.Locations.Save(ctx, small); err != nil {
		t.Fatal(err)
	}
	w.Handling.Set(small.ID(), container.HandlingCase)
	if _, err := w.Stow.Execute(ctx, "LPN-1", small.ID()); err == nil {
		t.Fatal("a case of 12 fitted in a bin of 6")
	}
	if len(w.counted.parts) != 0 || w.log.Len() != 0 {
		t.Fatalf("a refused stow reported %v: %s", w.counted.parts, w.log)
	}
}

// commitFails runs the work and then fails, as a commit does.
type commitFails struct{}

func (commitFails) Execute(ctx context.Context, fn func(context.Context) error) error {
	if err := fn(ctx); err != nil {
		return err
	}
	return errFake
}

func (w *lotWorld) assertNothingReported(t *testing.T, operation string) {
	t.Helper()
	if len(w.counted.parts) != 0 || w.log.Len() != 0 {
		t.Errorf("a rolled back %s reported %v: %s", operation, w.counted.parts, w.log)
	}
}

func TestUnusableLabelTextIsNotReportedWhenTheCommitFails(t *testing.T) {
	w := newLotWorld(t)
	w.sealed(t, "LPN-1", "L1", "soon")
	w.Stow.UnitOfWork = commitFails{}
	if _, err := w.Stow.Execute(ctx, "LPN-1", lotCaseBin); !errors.Is(err, errFake) {
		t.Fatalf("stow: %v", err)
	}
	w.assertNothingReported(t, "stow")

	w = newLotWorld(t)
	w.sealed(t, "LPN-1", "L1", "soon")
	w.stow(t, "LPN-1", lotCaseBin)
	w.unitOf(t, "LPN-1").WithLotDate(stock.LotDate{})
	w.counted.parts = nil
	w.log.Reset()
	w.Break.UnitOfWork = commitFails{}
	if _, err := w.Break.Execute(ctx, "LPN-1", lotLooseBin); !errors.Is(err, errFake) {
		t.Fatalf("break: %v", err)
	}
	w.assertNothingReported(t, "break")
}

func TestRestowKeepsTheUnitsLotAndDate(t *testing.T) {
	for name, own := range map[string]stock.LotDate{
		"lot and date": lotDate(t, "L9", "2029-09-09"),
		"lot only":     lotDate(t, "L9", ""),
	} {
		t.Run(name, func(t *testing.T) {
			w := newLotWorld(t)
			w.sealed(t, "LPN-1", "L1", "2027-03-01")
			w.stow(t, "LPN-1", lotCaseBin)
			w.unitOf(t, "LPN-1").WithLotDate(own)
			w.stow(t, "LPN-1", lotCaseBin2)
			if got := w.unitOf(t, "LPN-1").LotDate(); !got.Equal(own) {
				t.Fatalf("restow changed the lot date to %+v, want %+v", got, own)
			}
		})
	}
}

// A case stowed before units carried a lot and date has an undated unit beside
// a container that still says both.
func TestRestowDatesAnUndatedUnitFromItsContainer(t *testing.T) {
	w := newLotWorld(t)
	w.sealed(t, "LPN-1", "L1", "soon")
	w.stow(t, "LPN-1", lotCaseBin)
	w.unitOf(t, "LPN-1").WithLotDate(stock.LotDate{})
	w.counted.parts = nil
	w.stow(t, "LPN-1", lotCaseBin2)
	if got := w.unitOf(t, "LPN-1").LotDate(); !got.Equal(lotDate(t, "L1", "")) {
		t.Fatalf("restow left the unit with %+v, want lot L1", got)
	}
	if !reflect.DeepEqual(w.counted.parts, []ports.LotDatePart{ports.LotDatePartExpiry}) {
		t.Fatalf("counted %v, want the expiry", w.counted.parts)
	}
}
