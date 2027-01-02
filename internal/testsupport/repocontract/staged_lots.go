package repocontract

import (
	"context"
	"slices"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// StagedLotsContract pins that the lots of a row round-trip with it, per key,
// and that a saved row holds exactly the lots it was saved with.
func StagedLotsContract(t *testing.T, repo ports.StagedStockRepo) {
	t.Helper()
	dated := mustLotDate(t, "L1", "2027-03-31")
	lotOnly := mustLotDate(t, "L2", "")
	dateOnly := mustLotDate(t, "", "2027-01-31")
	row := mustLock(t, repo, "SKU-STG-L", "")
	for _, d := range []stock.LotDate{dated, lotOnly, dateOnly, dated} {
		if err := row.ReceiveDated(2, d); err != nil {
			t.Fatal(err)
		}
	}
	mustSave(t, repo, row)
	assertStagedLots(t, repo, "SKU-STG-L", "", []stock.StagedLot{
		{LotDate: dateOnly, Quantity: 2}, {LotDate: dated, Quantity: 4}, {LotDate: lotOnly, Quantity: 2},
	})
	assertStagedLots(t, repo, "SKU-STG-L", "seller-a", nil)

	row = mustLock(t, repo, "SKU-STG-L", "")
	if _, _, err := row.Stow(5); err != nil {
		t.Fatal(err)
	}
	mustSave(t, repo, row)
	assertStagedLots(t, repo, "SKU-STG-L", "", []stock.StagedLot{{LotDate: dateOnly, Quantity: 2}, {LotDate: dated, Quantity: 1}})
}

// ShelfLifeRuleRepoContract pins ports.ShelfLifeRuleRepo: a rule round-trips
// and only a newer version replaces it.
func ShelfLifeRuleRepoContract(t *testing.T, repo ports.ShelfLifeRuleRepo) {
	t.Helper()
	ctx := context.Background()
	if _, found, err := repo.Find(ctx, "SKU-SL"); err != nil || found {
		t.Fatalf("unknown sku: %v %v", found, err)
	}
	first := stock.ShelfLifeRule{
		SKU: "SKU-SL", Basis: stock.DateBasisExpiry, TotalShelfLifeDays: 30, MinDaysAtReceipt: 10, MinDaysAtShip: 5, Version: 2,
	}
	save := func(r stock.ShelfLifeRule, want bool) {
		t.Helper()
		if got, err := repo.SaveIfNewer(ctx, r); err != nil || got != want {
			t.Fatalf("save %+v: %v %v, want %v", r, got, err, want)
		}
	}
	save(first, true)
	older := first
	older.Basis, older.Version = stock.DateBasisBestBefore, 1
	save(older, false)
	older.Version = 2
	save(older, false)
	if got, found, err := repo.Find(ctx, "SKU-SL"); err != nil || !found || got != first {
		t.Fatalf("stored %+v %v %v, want %+v", got, found, err, first)
	}
	newer := stock.ShelfLifeRule{SKU: "SKU-SL", Basis: stock.DateBasisNone, Version: 3}
	save(newer, true)
	if got, _, err := repo.Find(ctx, "SKU-SL"); err != nil || got != newer {
		t.Fatalf("replaced %+v %v, want %+v", got, err, newer)
	}
}

func mustLotDate(t *testing.T, lot, expiresOn string) stock.LotDate {
	t.Helper()
	d, err := stock.NewLotDate(lot, expiresOn)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func assertStagedLots(t *testing.T, repo ports.StagedStockRepo, sku shared.SKU, owner shared.OwnerRef, want []stock.StagedLot) {
	t.Helper()
	if got := mustLock(t, repo, sku, owner).Lots(); !slices.Equal(got, want) {
		t.Fatalf("%s/%s lots %+v, want %+v", sku, owner, got, want)
	}
}
