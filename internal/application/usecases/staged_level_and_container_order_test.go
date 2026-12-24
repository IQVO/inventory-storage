package usecases_test

import (
	"context"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/container"
)

// A seller's loose stow moves the SELLER's bin level (levels are keyed by
// owner, ADR 0045), never the fleet level, so the seller's downstream level
// stays current (ADR 0058).
func TestStowStock_ASellersLooseStowRaisesTheSellersBinLevel(t *testing.T) {
	e := newLevelEnv(t)
	if _, err := e.stowUC().ExecuteFor(context.Background(), mustSKU(t, "SKU-1"), "seller-a", mustQty(t, 5), lvBinA); err != nil {
		t.Fatal(err)
	}
	evs := e.levelEvents()
	if len(evs) != 1 {
		t.Fatalf("level events = %d, want 1", len(evs))
	}
	if evs[0].OwnerRef != "seller-a" || evs[0].OnHand.Int() != 5 {
		t.Fatalf("level event owner %q onHand %d, want seller-a and 5", evs[0].OwnerRef, evs[0].OnHand.Int())
	}
}

// The first stow of a sealed case takes the staged row before it writes the
// bin (ADR 0058 decision 6), like StowStock and FillTote.
func TestStowContainer_LocksTheStagedRowBeforeItWritesTheBin(t *testing.T) {
	w, ledger, _ := stagedCW()
	w.bin(t, "S1-A-Z-1-1-1-1", "S1", 100, container.HandlingCase)
	w.registered(t, "LPN-1")
	order := &lockOrder{}
	w.Stow.Staged = &usecases.StagedDraw{Repo: orderedStaged{ledger, order}}
	w.Stow.Locations = orderedBins{w.Stow.Locations, order}
	if _, err := w.Stow.Execute(ctx, "LPN-1", "S1-A-Z-1-1-1-1"); err != nil {
		t.Fatal(err)
	}
	if firstOf(order.steps) != "staged" {
		t.Fatalf("lock order %v, want the staged row first", order.steps)
	}
}
