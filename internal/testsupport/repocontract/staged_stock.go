// Package repocontract holds repository contract tests that every adapter of a
// port runs, so the in-memory twin and the Postgres repository cannot drift.
package repocontract

import (
	"context"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// StagedStockRepoContract pins the ports.StagedStockRepo behaviour: an
// unknown key locks as an empty row, Save round-trips, keys are per (sku,
// owner), and a fleet-owned row is distinct from an owner's row. repo must be
// empty for the SKUs used here.
func StagedStockRepoContract(t *testing.T, repo ports.StagedStockRepo) {
	t.Helper()
	empty := mustLock(t, repo, "SKU-STG-1", "")
	if empty.Quantity() != 0 || empty.SKU() != "SKU-STG-1" || empty.OwnerRef() != "" {
		t.Fatalf("unknown key: %+v", empty)
	}
	mustReceive(t, empty, 5)
	mustSave(t, repo, empty)

	owned := mustLock(t, repo, "SKU-STG-1", "seller-a")
	if owned.Quantity() != 0 {
		t.Fatalf("owner row shares the fleet row: %d", owned.Quantity())
	}
	mustReceive(t, owned, 2)
	mustSave(t, repo, owned)

	fleet := mustLock(t, repo, "SKU-STG-1", "")
	if fleet.Quantity() != 5 {
		t.Fatalf("fleet row after save: %d", fleet.Quantity())
	}
	if _, _, err := fleet.Stow(5); err != nil {
		t.Fatal(err)
	}
	mustSave(t, repo, fleet)

	assertStaged(t, repo, "SKU-STG-1", "", 0)
	assertStaged(t, repo, "SKU-STG-1", "seller-a", 2)
	assertStaged(t, repo, "SKU-STG-2", "seller-a", 0)
}

func mustLock(t *testing.T, repo ports.StagedStockRepo, sku shared.SKU, owner shared.OwnerRef) *stock.StagedStock {
	t.Helper()
	row, err := repo.Lock(context.Background(), sku, owner)
	if err != nil {
		t.Fatalf("lock %s/%s: %v", sku, owner, err)
	}
	return row
}

func mustReceive(t *testing.T, row *stock.StagedStock, n int) {
	t.Helper()
	if err := row.Receive(n); err != nil {
		t.Fatal(err)
	}
}

func mustSave(t *testing.T, repo ports.StagedStockRepo, row *stock.StagedStock) {
	t.Helper()
	if err := repo.Save(context.Background(), row); err != nil {
		t.Fatalf("save: %v", err)
	}
}

func assertStaged(t *testing.T, repo ports.StagedStockRepo, sku shared.SKU, owner shared.OwnerRef, want int) {
	t.Helper()
	if got := mustLock(t, repo, sku, owner).Quantity(); got != want {
		t.Fatalf("%s/%s staged %d, want %d", sku, owner, got, want)
	}
}
