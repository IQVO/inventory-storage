package reservation_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

func TestReservation_MoveAllocation(t *testing.T) {
	a := func(unit string, q shared.Quantity, lpn string) reservation.Allocation {
		return reservation.Allocation{StockUnitID: unit, BinID: "A-1-1", Quantity: q, ContainerLPN: lpn}
	}
	cases := []struct {
		name      string
		move      shared.Quantity
		wantMoved shared.Quantity
		want      []reservation.Allocation
	}{
		{"nothing", 0, 0, []reservation.Allocation{a("u1", 4, "LPN"), a("u9", 2, "")}},
		{"part", 1, 1, []reservation.Allocation{a("u1", 3, "LPN"), a("u2", 1, ""), a("u9", 2, "")}},
		{"all", 4, 4, []reservation.Allocation{a("u2", 4, ""), a("u9", 2, "")}},
		{"more than held", 7, 4, []reservation.Allocation{a("u2", 4, ""), a("u9", 2, "")}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res, err := reservation.New("r1", "SKU-1", 6, "d1", []reservation.Allocation{a("u1", 4, "LPN"), a("u9", 2, "")}, time.Unix(0, 0), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			if moved := res.MoveAllocation("u1", "u2", c.move); moved != c.wantMoved {
				t.Fatalf("moved=%d, want %d", moved, c.wantMoved)
			}
			if !reflect.DeepEqual(res.Allocations(), c.want) {
				t.Fatalf("allocations=%+v, want %+v", res.Allocations(), c.want)
			}
		})
	}
}
