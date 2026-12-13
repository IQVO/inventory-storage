package stock_test

import (
	"errors"
	"math"
	"testing"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

func TestStagedStock_StartsEmptyForItsKey(t *testing.T) {
	s := stock.NewStagedStock("SKU-1", "seller-a")
	if s.SKU() != "SKU-1" || s.OwnerRef() != "seller-a" || s.Quantity() != 0 {
		t.Fatalf("got %s/%s/%d", s.SKU(), s.OwnerRef(), s.Quantity())
	}
}

type stagedCase struct {
	name                string
	staged              int
	op                  string
	n                   int
	wantLeft, wantMoved int
	wantShort           int
	wantDrawn           int
	wantOverdraw        int
}

func stagedCases() []stagedCase {
	return []stagedCase{
		{name: "receive adds", staged: 3, op: "receive", n: 4, wantLeft: 7},
		{name: "stow within staged", staged: 5, op: "stow", n: 2, wantLeft: 3, wantDrawn: 2},
		{name: "stow of all staged", staged: 5, op: "stow", n: 5, wantLeft: 0, wantDrawn: 5},
		{name: "stow beyond staged floors at zero", staged: 2, op: "stow", n: 5, wantLeft: 0, wantDrawn: 2, wantOverdraw: 3},
		{name: "stow with nothing staged", staged: 0, op: "stow", n: 4, wantLeft: 0, wantOverdraw: 4},
		{name: "hold of a fully staged line", staged: 6, op: "hold", n: 6, wantLeft: 0, wantMoved: 6},
		{name: "hold of part of the staged stock", staged: 6, op: "hold", n: 2, wantLeft: 4, wantMoved: 2},
		{name: "hold after part was stowed", staged: 2, op: "hold", n: 5, wantLeft: 0, wantMoved: 2, wantShort: 3},
		{name: "hold with nothing staged", staged: 0, op: "hold", n: 3, wantLeft: 0, wantShort: 3},
	}
}

// applyStaged runs one ledger operation and returns moved, shortfall, drawn
// and overdraw (zero for the operations that do not report them).
func applyStaged(t *testing.T, s *stock.StagedStock, op string, n int) (moved, short, drawn, over int) {
	t.Helper()
	var err error
	switch op {
	case "receive":
		err = s.Receive(n)
	case "stow":
		drawn, over, err = s.Stow(n)
	case "hold":
		moved, short, err = s.Hold(n)
	}
	if err != nil {
		t.Fatal(err)
	}
	return moved, short, drawn, over
}

func TestStagedStock_Ledger(t *testing.T) {
	for _, tc := range stagedCases() {
		t.Run(tc.name, func(t *testing.T) {
			s := stock.NewStagedStock("SKU-1", "")
			if tc.staged > 0 {
				if err := s.Receive(tc.staged); err != nil {
					t.Fatal(err)
				}
			}
			moved, short, drawn, over := applyStaged(t, s, tc.op, tc.n)
			if s.Quantity() != tc.wantLeft || moved != tc.wantMoved || short != tc.wantShort || drawn != tc.wantDrawn || over != tc.wantOverdraw {
				t.Errorf("left %d moved %d short %d drawn %d overdraw %d, want %d %d %d %d %d",
					s.Quantity(), moved, short, drawn, over, tc.wantLeft, tc.wantMoved, tc.wantShort, tc.wantDrawn, tc.wantOverdraw)
			}
		})
	}
}

func TestStagedStock_RefusesANonPositiveQuantity(t *testing.T) {
	for _, n := range []int{0, -1} {
		s := stock.NewStagedStock("SKU-1", "")
		if err := s.Receive(n); !errors.Is(err, shared.ErrZeroQuantity) {
			t.Errorf("Receive(%d) = %v", n, err)
		}
		if _, _, err := s.Stow(n); !errors.Is(err, shared.ErrZeroQuantity) {
			t.Errorf("Stow(%d) = %v", n, err)
		}
		if _, _, err := s.Hold(n); !errors.Is(err, shared.ErrZeroQuantity) {
			t.Errorf("Hold(%d) = %v", n, err)
		}
		if s.Quantity() != 0 {
			t.Errorf("quantity moved to %d", s.Quantity())
		}
	}
}

// One unit is the smallest quantity every operation accepts.
func TestStagedStock_AcceptsASingleUnit(t *testing.T) {
	s := stock.NewStagedStock("SKU-1", "")
	if err := s.Receive(1); err != nil || s.Quantity() != 1 {
		t.Fatalf("Receive(1): %v, quantity %d", err, s.Quantity())
	}
	if err := s.Receive(1); err != nil || s.Quantity() != 2 {
		t.Fatalf("second Receive(1): %v, quantity %d", err, s.Quantity())
	}
	if drawn, over, err := s.Stow(1); err != nil || drawn != 1 || over != 0 {
		t.Fatalf("Stow(1) = %d, %d, %v", drawn, over, err)
	}
	if moved, short, err := s.Hold(1); err != nil || moved != 1 || short != 0 || s.Quantity() != 0 {
		t.Fatalf("Hold(1) = %d, %d, %v, left %d", moved, short, err, s.Quantity())
	}
}

// The staged total is a BIGINT: a receipt that would wrap it is refused and
// changes nothing (reviewer probes L1, L4). A total above int32 is valid.
func TestStagedStock_ReceiveRefusesASumThatWouldOverflow(t *testing.T) {
	cases := []struct {
		name         string
		staged, n    int
		wantErr      bool
		wantQuantity int
	}{
		{name: "above the int32 range is valid", staged: math.MaxInt32, n: 1, wantQuantity: math.MaxInt32 + 1},
		{name: "up to the maximum", staged: math.MaxInt64 - 1, n: 1, wantQuantity: math.MaxInt64},
		{name: "one past the maximum", staged: math.MaxInt64, n: 1, wantErr: true, wantQuantity: math.MaxInt64},
		{name: "a sum that would wrap (L1)", staged: math.MaxInt64 - 10, n: 100, wantErr: true, wantQuantity: math.MaxInt64 - 10},
		{name: "a restage onto a near-full row (L4)", staged: math.MaxInt64 - 1, n: 5, wantErr: true, wantQuantity: math.MaxInt64 - 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, err := stock.RehydrateStagedStock("SKU-1", "", tc.staged)
			if err != nil {
				t.Fatal(err)
			}
			err = s.Receive(tc.n)
			if tc.wantErr != errors.Is(err, stock.ErrStagedQuantityOverflow) {
				t.Fatalf("Receive(%d) on %d = %v, want overflow %v", tc.n, tc.staged, err, tc.wantErr)
			}
			if s.Quantity() != tc.wantQuantity {
				t.Fatalf("quantity %d, want %d", s.Quantity(), tc.wantQuantity)
			}
		})
	}
}

func TestRehydrateStagedStock(t *testing.T) {
	s, err := stock.RehydrateStagedStock("SKU-1", "seller-a", 9)
	if err != nil || s.Quantity() != 9 || s.SKU() != "SKU-1" || s.OwnerRef() != "seller-a" {
		t.Fatalf("got %+v, %v", s, err)
	}
	if _, err := stock.RehydrateStagedStock("SKU-1", "", -1); !errors.Is(err, shared.ErrNegativeQuantity) {
		t.Fatalf("a negative staged quantity was rehydrated: %v", err)
	}
	if z, err := stock.RehydrateStagedStock("SKU-1", "", 0); err != nil || z.Quantity() != 0 {
		t.Fatalf("zero row: %v", err)
	}
}
