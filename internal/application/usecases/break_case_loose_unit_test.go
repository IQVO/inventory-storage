package usecases_test

import (
	"testing"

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
