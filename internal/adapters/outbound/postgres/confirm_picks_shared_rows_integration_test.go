//go:build integration

package postgres_test

// Read-your-writes of the batch-wide pick scope (ADR 0059): a bin two
// reservations of one batch share, and a unit two
// reservations of one batch share, carry BOTH picks.

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// seedOneBinBatch seeds bin <p>-BIN (occupied = sum of units), the given units
// (10 each, reserved per allocs) and one line-1 reservation per entry of
// allocs (reservation id -> unit suffix), 2 each.
func seedOneBinBatch(t *testing.T, f guardFixture, p, demand string, units []string, allocs map[string]string, now time.Time) {
	t.Helper()
	ctx := context.Background()
	sku, _ := shared.NewSKU(orderSKU)
	one := 1
	binID, _ := shared.NewBinId(p + "-BIN")
	bin, err := location.NewBin(binID, mustQty(t, 100))
	if err != nil {
		t.Fatal(err)
	}
	if err := bin.Occupy(mustQty(t, 10*len(units))); err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewLocationRepo(f.pool).Save(ctx, bin); err != nil {
		t.Fatal(err)
	}
	perUnit := map[string]int{}
	for _, u := range allocs {
		perUnit[u] += 2
	}
	for _, u := range units {
		unit, err := stock.NewStockUnit("su-"+p+"-"+u, sku, binID, mustQty(t, 10))
		if err != nil {
			t.Fatal(err)
		}
		if err := unit.Reserve(mustQty(t, perUnit[u])); err != nil {
			t.Fatal(err)
		}
		if err := f.stock.Save(ctx, unit); err != nil {
			t.Fatal(err)
		}
	}
	for id, u := range allocs {
		res, err := reservation.NewForLine(id, sku, mustQty(t, 2), demand, &one,
			[]reservation.Allocation{{StockUnitID: "su-" + p + "-" + u, BinID: binID, Quantity: mustQty(t, 2)}}, now, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.res.Save(ctx, res); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPostgres_ConfirmPicksForOrder_TwoUnitsInOneBin_TheBinReleasesBoth(t *testing.T) {
	f := newGuardFixture(t)
	now := time.Now().UTC().Truncate(time.Second)
	seedOneBinBatch(t, f, "cpbin", "it-cpbin", []string{"a", "b"}, map[string]string{"res-cpbin-1": "a", "res-cpbin-2": "b"}, now)
	result, err := f.confirmPicks(f.stock, postgres.NewLocationRepo(f.pool), now).Execute(context.Background(), pickOfLineOne("evt-cpbin", "it-cpbin"))
	if err != nil || result.Confirmed != 2 {
		t.Fatalf("%+v %v, want both confirmed", result, err)
	}
	if occ := f.count(t, `SELECT occupied FROM bins WHERE id = 'cpbin-BIN'`); occ != 16 {
		t.Fatalf("bin occupied %d after picking 2+2 of 20, want 16 (a pick's bin release was lost)", occ)
	}
	if qty := f.count(t, `SELECT COALESCE(SUM(quantity),0) FROM stock_units WHERE id LIKE 'su-cpbin-%'`); qty != 16 {
		t.Fatalf("units hold %d, want 16", qty)
	}
	f.assertStockMatchesActive(t)
}

func TestPostgres_ConfirmPicksForOrder_OneUnitOfTwoReservations_CarriesBothPicks(t *testing.T) {
	f := newGuardFixture(t)
	now := time.Now().UTC().Truncate(time.Second)
	seedOneBinBatch(t, f, "cpsu", "it-cpsu", []string{"a"}, map[string]string{"res-cpsu-1": "a", "res-cpsu-2": "a"}, now)
	result, err := f.confirmPicks(f.stock, postgres.NewLocationRepo(f.pool), now).Execute(context.Background(), pickOfLineOne("evt-cpsu", "it-cpsu"))
	if err != nil || result.Confirmed != 2 {
		t.Fatalf("%+v %v, want both confirmed", result, err)
	}
	if qty := f.count(t, `SELECT quantity FROM stock_units WHERE id = 'su-cpsu-a'`); qty != 6 {
		t.Fatalf("unit holds %d after picking 2+2 of 10, want 6", qty)
	}
	if occ := f.count(t, `SELECT occupied FROM bins WHERE id = 'cpsu-BIN'`); occ != 6 {
		t.Fatalf("bin occupied %d, want 6", occ)
	}
	f.assertStockMatchesActive(t)
}
