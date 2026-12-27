package reservation_test

import (
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// Moving a share between stock units never creates or loses reserved eaches.
func TestMoveAllocationConservesQuantityProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		held := shared.Quantity(rapid.IntRange(1, 50).Draw(t, "held"))
		other := shared.Quantity(rapid.IntRange(1, 50).Draw(t, "other"))
		ask := shared.Quantity(rapid.IntRange(0, 60).Draw(t, "ask"))
		res, err := reservation.New("r1", "SKU-1", held+other, "d1", []reservation.Allocation{
			{StockUnitID: "from", BinID: "A-1-1", Quantity: held},
			{StockUnitID: "other", BinID: "A-1-1", Quantity: other},
		}, time.Unix(0, 0), time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		moved := res.MoveAllocation("from", "to", ask)
		byUnit := map[string]shared.Quantity{}
		for _, a := range res.Allocations() {
			if a.Quantity <= 0 {
				t.Fatalf("empty allocation %+v", a)
			}
			byUnit[a.StockUnitID] += a.Quantity
		}
		if moved != min(ask, held) || byUnit["to"] != moved || byUnit["from"] != held-moved || byUnit["other"] != other {
			t.Fatalf("moved=%d allocations=%v (held %d, asked %d)", moved, byUnit, held, ask)
		}
	})
}
