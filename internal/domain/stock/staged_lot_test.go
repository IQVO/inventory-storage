package stock

import (
	"math"
	"reflect"
	"testing"
)

func lotDate(t *testing.T, lot, date string) LotDate {
	t.Helper()
	d, err := NewLotDate(lot, date)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestStagedStockKeepsDatesApart(t *testing.T) {
	early, late, lotOnly := lotDate(t, "A", "2027-01-01"), lotDate(t, "B", "2027-02-01"), lotDate(t, "C", "")
	s := NewStagedStock("SKU-1", "")
	for _, in := range []struct {
		n int
		d LotDate
	}{{2, late}, {3, early}, {1, late}, {4, LotDate{}}, {5, lotOnly}} {
		if err := s.ReceiveDated(in.n, in.d); err != nil {
			t.Fatal(err)
		}
	}
	assertLots(t, s, 15, StagedLot{early, 3}, StagedLot{late, 3}, StagedLot{lotOnly, 5})

	// A draw takes the undated units first, then from the end of the order.
	if _, _, err := s.Stow(4); err != nil {
		t.Fatal(err)
	}
	assertLots(t, s, 11, StagedLot{early, 3}, StagedLot{late, 3}, StagedLot{lotOnly, 5})
	if _, _, err := s.Stow(6); err != nil {
		t.Fatal(err)
	}
	assertLots(t, s, 5, StagedLot{early, 3}, StagedLot{late, 2})
	if _, _, err := s.Hold(9); err != nil {
		t.Fatal(err)
	}
	assertLots(t, s, 0)
}

func TestStagedStockHoldLotTakesTheNamedLotFirst(t *testing.T) {
	early, late := lotDate(t, "A", "2027-01-01"), lotDate(t, "B", "2027-02-01")
	s := NewStagedStock("SKU-1", "")
	_ = s.ReceiveDated(3, early)
	_ = s.ReceiveDated(3, late)
	_ = s.Receive(2)

	moved, short, err := s.HoldLot(2, early)
	if err != nil || moved != 2 || short != 0 {
		t.Fatalf("moved %d short %d err %v", moved, short, err)
	}
	assertLots(t, s, 6, StagedLot{early, 1}, StagedLot{late, 3})
	// More than the lot holds: the rest comes from the undated units.
	if _, _, err := s.HoldLot(2, early); err != nil {
		t.Fatal(err)
	}
	assertLots(t, s, 4, StagedLot{late, 3})
	// A lot nothing is staged for draws like an unnamed hold.
	if _, _, err := s.HoldLot(2, early); err != nil {
		t.Fatal(err)
	}
	assertLots(t, s, 2, StagedLot{late, 2})
	if _, _, err := s.HoldLot(0, late); err == nil {
		t.Fatal("zero must be refused")
	}
}

func TestStagedStockRefusedReceiptLeavesTheLots(t *testing.T) {
	d := lotDate(t, "A", "2027-01-01")
	s := NewStagedStock("SKU-1", "")
	_ = s.ReceiveDated(1, d)
	if err := s.ReceiveDated(math.MaxInt64, d); err == nil {
		t.Fatal("overflow must be refused")
	}
	if err := s.ReceiveDated(0, d); err == nil {
		t.Fatal("zero must be refused")
	}
	assertLots(t, s, 1, StagedLot{d, 1})
}

// A release that does not know the lots draws the total only, so a stored row
// can hold lots above its quantity.
func TestRehydrateStagedStockTrimsLotsToTheQuantity(t *testing.T) {
	early, late := lotDate(t, "A", "2027-01-01"), lotDate(t, "B", "2027-02-01")
	s, err := RehydrateStagedStock("SKU-1", "", 4, StagedLot{late, 3}, StagedLot{early, 3})
	if err != nil {
		t.Fatal(err)
	}
	assertLots(t, s, 4, StagedLot{early, 3}, StagedLot{late, 1})
	for _, bad := range []StagedLot{{LotDate{}, 1}, {early, 0}} {
		if _, err := RehydrateStagedStock("SKU-1", "", 4, bad); err == nil {
			t.Fatalf("%+v must be refused", bad)
		}
	}
}

func assertLots(t *testing.T, s *StagedStock, quantity int, want ...StagedLot) {
	t.Helper()
	got := s.Lots()
	if s.Quantity() != quantity || len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
		t.Fatalf("quantity %d lots %v, want %d %v", s.Quantity(), got, quantity, want)
	}
}
