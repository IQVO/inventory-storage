package usecases_test

import (
	"testing"
)

// A loose stow of a seller's units draws the seller's staged row (B-IS-R5,
// reviewer F5): afterwards a seller's hold of the same units finds nothing
// staged, so nothing already in a bin is held a second time.
func TestStowStock_ASellersLooseStowDrawsTheSellersRow(t *testing.T) {
	w := newStagedWorld(t)
	if _, err := w.receive.ExecuteFor(ctx, "SKU-1", "seller-a", mustQty(t, 5)); err != nil {
		t.Fatal(err)
	}
	unit, err := w.stow.ExecuteFor(ctx, "SKU-1", "seller-a", mustQty(t, 5), mustBinID(t, "A-1-1"))
	if err != nil {
		t.Fatal(err)
	}
	if unit.OwnerRef() != "seller-a" {
		t.Fatalf("stowed unit owner %q, want seller-a", unit.OwnerRef())
	}
	if got := w.stagedQty(t, "seller-a"); got != 0 || w.overdraw.units != 0 {
		t.Fatalf("seller-a staged %d overdraw %d, want 0 and 0", got, w.overdraw.units)
	}
	if _, err := w.hold.Execute(ctx, receivingHold("ce-l1", 5, "SUSPECT")); err != nil {
		t.Fatal(err)
	}
	got := w.shortfalls()
	if len(w.held.All()) != 0 || len(got) != 1 || got[0].MovedQuantity != 0 || got[0].ShortfallQuantity != 5 {
		t.Fatalf("held %v shortfalls %+v, want nothing held and a shortfall of 5", w.held.All(), got)
	}
}
