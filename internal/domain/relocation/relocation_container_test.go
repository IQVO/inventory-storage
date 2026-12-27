package relocation

import (
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

func toteUnit(t *testing.T, id string, qty int) *stock.StockUnit {
	t.Helper()
	u, err := stock.NewToteUnit(id, "SKU-1", fromCode, shared.Quantity(qty), "WH1", "", "TOTE-1")
	if err != nil {
		t.Fatal(err)
	}
	return u
}

// A relocation moves eaches that stand in the bin. The ones in a tote move with
// their tote, so a unit in a container is never drawn, whatever its id.
func TestApply_NeverDrawsFromAContainer(t *testing.T) {
	r, _ := New(validSpec()) // 5 units
	from, to := bins(20, 20, 0)
	tote := toteUnit(t, "su-1", 10)
	free := unitAt(t, "su-2", fromCode, 6, 0)

	if _, err := r.Apply([]*stock.StockUnit{tote, free}, from, to, ids("su-dest"), at); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if tote.Quantity() != 10 || free.Quantity() != 1 {
		t.Fatalf("tote holds %d and the bin %d, want 10 and 1", tote.Quantity(), free.Quantity())
	}
	assertLegs(t, r.Legs(), []Leg{{StockUnitID: "su-2", Quantity: 5, DestinationStockUnitID: "su-dest"}})
}

func TestApply_StockInAContainerDoesNotCoverAMove(t *testing.T) {
	r, _ := New(validSpec()) // 5 units
	from, to := bins(14, 20, 0)
	tote := toteUnit(t, "su-1", 10)
	free := unitAt(t, "su-2", fromCode, 4, 0)

	if _, err := r.Apply([]*stock.StockUnit{tote, free}, from, to, ids("su-dest"), at); !errors.Is(err, stock.ErrInsufficientUsable) {
		t.Fatalf("err = %v, want ErrInsufficientUsable: only 4 of the 5 are outside the tote", err)
	}
	if tote.Quantity() != 10 || free.Quantity() != 4 || from.Occupied() != 14 || to.Occupied() != 0 {
		t.Fatal("a rejected relocation changed a unit or a bin")
	}
}
