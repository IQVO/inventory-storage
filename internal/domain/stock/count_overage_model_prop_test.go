package stock

import (
	"errors"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// overageModel is the oracle for a CountOverage (ADR 0062-style approve/reject flow): an
// OPEN overage takes exactly one final decision; the decision records the note, the time
// and (on approval) the SKU and the stock unit it created.
type overageModel struct {
	state     OverageState
	sku       shared.SKU
	unitID    string
	note      string
	decidedAt time.Time
}

type overageHarness struct {
	o    *CountOverage
	m    overageModel
	at   time.Time
	step int
}

var overageSKUs = []shared.SKU{"", "SKU-1", "SKU-2"}

// drawNote draws notes around the 500-rune limit, in one- and two-byte runes so a byte
// count instead of a rune count is caught.
func drawNote(t *rapid.T) string {
	n := rapid.SampledFrom([]int{0, 1, MaxOverageNote - 1, MaxOverageNote, MaxOverageNote + 1}).Draw(t, "noteLen")
	return strings.Repeat(rapid.SampledFrom([]string{"a", "é"}).Draw(t, "noteRune"), n)
}

func (h *overageHarness) next() time.Time {
	h.step++
	return h.at.Add(time.Duration(h.step) * time.Minute)
}

// skuErr predicts ResolveSKU: closed first, then a missing SKU on both sides, then a
// supplied SKU that contradicts the recorded one.
func (h *overageHarness) skuErr(supplied shared.SKU) (shared.SKU, error) {
	switch {
	case h.m.state != OverageOpen:
		return "", ErrCountOverageClosed
	case h.m.sku == "" && supplied == "":
		return "", ErrOverageSKURequired
	case h.m.sku == "":
		return supplied, nil
	case supplied != "" && supplied != h.m.sku:
		return "", ErrOverageSKUMismatch
	}
	return h.m.sku, nil
}

func noteErr(note string) error {
	if len([]rune(note)) > MaxOverageNote {
		return ErrOverageNoteTooLong
	}
	return nil
}

func (h *overageHarness) expect(t *rapid.T, name string, got, want error, apply func()) {
	if want != nil {
		if !errors.Is(got, want) {
			t.Fatalf("%s: got %v, want %v (model %+v)", name, got, want, h.m)
		}
	} else {
		if got != nil {
			t.Fatalf("%s: unexpected %v (model %+v)", name, got, h.m)
		}
		apply()
	}
	h.check(t)
}

func (h *overageHarness) resolve(t *rapid.T) {
	supplied := rapid.SampledFrom(overageSKUs).Draw(t, "supplied")
	wantSKU, want := h.skuErr(supplied)
	got, err := h.o.ResolveSKU(supplied)
	if err == nil && got != wantSKU {
		t.Fatalf("ResolveSKU(%q) = %q, want %q", supplied, got, wantSKU)
	}
	h.expect(t, "resolveSKU", err, want, func() {})
}

func (h *overageHarness) approve(t *rapid.T) {
	supplied := rapid.SampledFrom(overageSKUs).Draw(t, "supplied")
	unitID := rapid.SampledFrom([]string{"", "su-9"}).Draw(t, "unitID")
	note, at := drawNote(t), h.next()
	sku, want := h.skuErr(supplied)
	if want == nil {
		want = noteErr(note)
	}
	h.expect(t, "approve", h.o.Approve(supplied, unitID, note, at), want, func() {
		h.m = overageModel{state: OverageApproved, sku: sku, unitID: unitID, note: note, decidedAt: at}
	})
}

func (h *overageHarness) reject(t *rapid.T) {
	note, at := drawNote(t), h.next()
	want := noteErr(note)
	if h.m.state != OverageOpen {
		want = ErrCountOverageClosed
	}
	h.expect(t, "reject", h.o.Reject(note, at), want, func() {
		h.m.state, h.m.note, h.m.decidedAt = OverageRejected, note, at
	})
}

// check compares every getter with the model and the persisted record round trip.
func (h *overageHarness) check(t *rapid.T) {
	o, m := h.o, h.m
	if o.State() != m.state || o.SKU() != m.sku || o.StockUnitID() != m.unitID || o.Note() != m.note || !o.DecidedAt().Equal(m.decidedAt) {
		t.Fatalf("overage state=%s sku=%q unit=%q note(len %d) at=%v, model %+v", o.State(), o.SKU(), o.StockUnitID(), len(o.Note()), o.DecidedAt(), m)
	}
	if o.Version() != 1 || o.Quantity() != 4 || o.BinID() != "A-1-1" || o.CountID() != "count-1" || o.OwnerRef() != "seller-1" {
		t.Fatalf("overage source changed: %+v", *o)
	}
	back := RehydrateCountOverage(OverageRecord{
		ID: o.ID(), State: o.State(), DetectedAt: o.DetectedAt(), DecidedAt: o.DecidedAt(), Note: o.Note(),
		StockUnitID: o.StockUnitID(), Version: o.Version(),
		Source: OverageSource{CountID: o.CountID(), BinID: o.BinID(), SKU: o.SKU(), OwnerRef: o.OwnerRef(), Quantity: o.Quantity()},
	})
	if *back != *o {
		t.Fatalf("rehydrate round trip: %+v != %+v", *back, *o)
	}
}

func runCountOverageModel(t *rapid.T, cov *modelCoverage) {
	at := time.Date(2026, 3, 1, 8, 0, 0, 0, time.UTC)
	recorded := rapid.SampledFrom([]shared.SKU{"", "SKU-1"}).Draw(t, "recordedSKU")
	o, err := NewCountOverage("ov-1", OverageSource{CountID: "count-1", BinID: "A-1-1", SKU: recorded, OwnerRef: "seller-1", Quantity: 4}, at)
	if err != nil {
		t.Fatalf("new overage: %v", err)
	}
	h := &overageHarness{o: o, m: overageModel{state: OverageOpen, sku: recorded}, at: at}
	cov.repeat(t, map[string]func(*rapid.T){"resolveSKU": h.resolve, "approve": h.approve, "reject": h.reject},
		h.check, func() string { return string(h.m.state) })
}

// TestCountOverageModelProp drives an overage through random ResolveSKU / Approve / Reject
// calls: only OPEN decides, a decision is final, refused calls change nothing.
func TestCountOverageModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runCountOverageModel(t, nil) })
}

func TestCountOverageModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runCountOverageModel(t, cov) })
	cov.require(t, string(OverageApproved), string(OverageRejected))
}
