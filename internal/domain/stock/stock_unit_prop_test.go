package stock

import (
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

type unitSnapshot struct {
	qty, reserved int
	state         State
}

func snap(u *StockUnit) unitSnapshot {
	return unitSnapshot{u.Quantity().Int(), u.Reserved().Int(), u.State()}
}

// unitHarness drives one StockUnit and checks every operation against the rule it
// documents: a refused operation changes nothing, a successful one moves exactly the
// quantity it was asked to move.
type unitHarness struct{ u *StockUnit }

func drawQty(t *rapid.T) shared.Quantity {
	q, err := shared.NewQuantity(rapid.IntRange(0, 25).Draw(t, "q"))
	if err != nil {
		t.Fatalf("quantity: %v", err)
	}
	return q
}

// attempt runs op and checks the before/after relation; dq and dr are the deltas of
// quantity and reserved a success must produce.
func (h *unitHarness) attempt(t *rapid.T, op func() error, dq, dr int) {
	before := snap(h.u)
	if err := op(); err != nil {
		if after := snap(h.u); after != before {
			t.Fatalf("refused op (%v) changed the unit: %+v -> %+v", err, before, after)
		}
		return
	}
	after := snap(h.u)
	if after.qty != before.qty+dq || after.reserved != before.reserved+dr {
		t.Fatalf("op moved qty %d->%d and reserved %d->%d, want deltas %d and %d",
			before.qty, after.qty, before.reserved, after.reserved, dq, dr)
	}
}

func (h *unitHarness) reserve(t *rapid.T) {
	q, usable := drawQty(t), h.u.Usable().Int()
	h.attempt(t, func() error {
		err := h.u.Reserve(q)
		if err == nil && q.Int() > usable {
			t.Fatalf("reserved %d with only %d usable", q.Int(), usable)
		}
		return err
	}, 0, q.Int())
}

func (h *unitHarness) release(t *rapid.T) {
	q := drawQty(t)
	h.attempt(t, func() error { return h.u.ReleaseReservation(q) }, 0, -q.Int())
}

func (h *unitHarness) pick(t *rapid.T) {
	q := drawQty(t)
	h.attempt(t, func() error { return h.u.Pick(q) }, -q.Int(), -q.Int())
}

func (h *unitHarness) relocateOut(t *rapid.T) {
	q := drawQty(t)
	h.attempt(t, func() error { return h.u.RelocateOut(q) }, -q.Int(), 0)
}

func (h *unitHarness) add(t *rapid.T) {
	q := drawQty(t)
	h.attempt(t, func() error { return h.u.AddQuantity(q) }, q.Int(), 0)
}

func (h *unitHarness) unlocate(*rapid.T) { h.u.MarkUnlocated() }

// check holds after every step: no negative quantity, reserved within on-hand, Usable
// equal to on-hand minus reserved (zero when the state makes it unusable), and a REMOVED
// unit holding nothing.
func (h *unitHarness) check(t *rapid.T) {
	s := snap(h.u)
	if s.qty < 0 || s.reserved < 0 || s.reserved > s.qty {
		t.Fatalf("quantities out of range: %+v", s)
	}
	want := s.qty - s.reserved
	switch s.state {
	case StateUnlocated, StateRemoved, StateHeld:
		want = 0
	}
	if h.u.Usable().Int() != want {
		t.Fatalf("usable %d, want %d (%+v)", h.u.Usable().Int(), want, s)
	}
	if s.state == StateRemoved && s.qty != 0 {
		t.Fatalf("REMOVED unit still holds %d", s.qty)
	}
}

// TestStockUnitQuantityInvariantsProp drives a StockUnit through random Reserve /
// ReleaseReservation / Pick / RelocateOut / AddQuantity / MarkUnlocated calls.
func TestStockUnitQuantityInvariantsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		bin, err := shared.NewBinId("A-1-1")
		if err != nil {
			t.Fatalf("bin: %v", err)
		}
		initial, err := shared.NewQuantity(rapid.IntRange(1, 25).Draw(t, "initial"))
		if err != nil {
			t.Fatalf("quantity: %v", err)
		}
		u, err := NewStockUnit("su-1", "SKU-1", bin, initial)
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		h := &unitHarness{u: u}
		t.Repeat(map[string]func(*rapid.T){
			"reserve": h.reserve, "release": h.release, "pick": h.pick,
			"relocateOut": h.relocateOut, "add": h.add, "unlocate": h.unlocate, "": h.check,
		})
	})
}
