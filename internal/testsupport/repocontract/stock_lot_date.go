package repocontract

import (
	"context"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// StockLotDateBin is the bin every unit of StockLotDateContract sits in. An
// adapter that checks bins must hold it before the contract runs.
const StockLotDateBin = shared.BinId("LOT-DATE-BIN")

const (
	lotDateSite = shared.SiteID("WH1")
	lotDateLPN  = "TOTE-LOT-DATE"
)

// stockReader is every read that answers stock units.
type stockReader interface {
	ports.StockRepo
	ports.ContainerStock
}

// StockLotDateContract pins that a stock unit's lot and expiry date survive a
// save through every read of the port, that saving the unit again keeps them,
// and that an undated unit reads back undated. It covers units with a site and
// units without one. repo must be empty.
func StockLotDateContract(t *testing.T, repo stockReader) {
	t.Helper()
	want := map[string]stock.LotDate{
		"su-dated":     lotDate(t, "L-1", "2027-03-15"),
		"su-lot-only":  lotDate(t, "L-1", ""),
		"su-date-only": lotDate(t, "", "2028-02-29"),
		"su-day-00":    lotDate(t, "L-2", "2027-02-00"),
		"su-undated":   {},
	}
	for id, d := range want {
		unit, err := stock.NewToteUnit(id, "SKU-LD", StockLotDateBin, 5, lotDateSite, "seller-a", lotDateLPN)
		if err != nil {
			t.Fatal(err)
		}
		saveUnit(t, repo, unit.WithLotDate(d))
	}
	assertLotDates(t, repo, want)

	for id := range want {
		unit := findUnit(t, repo, id)
		if err := unit.ReserveFor("seller-a", 2); err != nil {
			t.Fatal(err)
		}
		saveUnit(t, repo, unit)
	}
	assertLotDates(t, repo, want)

	corrected := lotDate(t, "L-9", "2027-06-30")
	saveUnit(t, repo, findUnit(t, repo, "su-undated").WithLotDate(corrected))
	saveUnit(t, repo, findUnit(t, repo, "su-dated").WithLotDate(stock.LotDate{}))
	want["su-undated"], want["su-dated"] = corrected, stock.LotDate{}
	assertLotDates(t, repo, want)

	if got := findUnit(t, repo, "su-lot-only"); got.Reserved() != 2 || got.OwnerRef() != "seller-a" || got.ContainerLPN() != lotDateLPN {
		t.Fatalf("the other facts changed: reserved %d owner %q container %q", got.Reserved(), got.OwnerRef(), got.ContainerLPN())
	}
	assertSitelessUnitKeepsItsLotDate(t, repo)
}

// assertSitelessUnitKeepsItsLotDate covers the unit a plain loose stow makes:
// it records no site. A read that lost its date would erase it for good on the
// next save, so the unit is saved again as read and checked once more.
func assertSitelessUnitKeepsItsLotDate(t *testing.T, repo stockReader) {
	t.Helper()
	const id, sku = "su-siteless", shared.SKU("SKU-LD-SITELESS")
	want := lotDate(t, "L-1", "2027-03-15")
	unit, err := stock.NewStockUnit(id, sku, StockLotDateBin, 5)
	if err != nil {
		t.Fatal(err)
	}
	saveUnit(t, repo, unit.WithLotDate(want))
	for _, after := range []string{"the first save", "a second save"} {
		got := findUnit(t, repo, id)
		if got.SiteID() != "" || !got.LotDate().Equal(want) {
			t.Fatalf("site-less unit after %s: site %q lot date %+v, want no site and %+v", after, got.SiteID(), got.LotDate(), want)
		}
		units, err := repo.FindBySKU(context.Background(), sku)
		if err != nil || len(units) != 1 || !units[0].LotDate().Equal(want) {
			t.Fatalf("FindBySKU after %s: %+v, %v, want one unit with %+v", after, units, err, want)
		}
		saveUnit(t, repo, got)
	}
}

func lotDate(t *testing.T, lot, expiresOn string) stock.LotDate {
	t.Helper()
	d, err := stock.NewLotDate(lot, expiresOn)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func saveUnit(t *testing.T, repo ports.StockRepo, unit *stock.StockUnit) {
	t.Helper()
	if err := repo.Save(context.Background(), unit); err != nil {
		t.Fatalf("save %s: %v", unit.ID(), err)
	}
}

func findUnit(t *testing.T, repo ports.StockRepo, id string) *stock.StockUnit {
	t.Helper()
	unit, err := repo.FindByID(context.Background(), id)
	if err != nil || unit == nil {
		t.Fatalf("find %s: %v, %v", id, unit, err)
	}
	return unit
}

// assertLotDates reads the units through every query and compares each lot date.
func assertLotDates(t *testing.T, repo stockReader, want map[string]stock.LotDate) {
	t.Helper()
	ctx := context.Background()
	for id, d := range want {
		if got := findUnit(t, repo, id).LotDate(); !got.Equal(d) {
			t.Fatalf("FindByID %s: lot date %+v, want %+v", id, got, d)
		}
	}
	reads := map[string]func() ([]*stock.StockUnit, error){
		"FindBySKU":       func() ([]*stock.StockUnit, error) { return repo.FindBySKU(ctx, "SKU-LD") },
		"FindByBin":       func() ([]*stock.StockUnit, error) { return repo.FindByBin(ctx, StockLotDateBin) },
		"FindBySKUAtSite": func() ([]*stock.StockUnit, error) { return repo.FindBySKUAtSite(ctx, "SKU-LD", lotDateSite) },
		"FindByContainer": func() ([]*stock.StockUnit, error) { return repo.FindByContainer(ctx, lotDateLPN) },
	}
	for name, read := range reads {
		units, err := read()
		if err != nil || len(units) != len(want) {
			t.Fatalf("%s: %d units, %v, want %d", name, len(units), err, len(want))
		}
		for _, u := range units {
			if !u.LotDate().Equal(want[u.ID()]) {
				t.Fatalf("%s %s: lot date %+v, want %+v", name, u.ID(), u.LotDate(), want[u.ID()])
			}
		}
	}
}
