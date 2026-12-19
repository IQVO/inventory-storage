package transfer

import (
	"errors"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// receiptModel is the oracle for a transfer Receipt: STAGED with a fixed variance
// (received - expected) until one MarkStowed with at least one leg makes it STOWED, which
// is terminal.
type receiptModel struct {
	state    ReceiptState
	legs     []StowLeg
	stowedAt time.Time
}

type receiptHarness struct {
	r                  *Receipt
	m                  receiptModel
	expected, received int
	at                 time.Time
	step               int
}

func (h *receiptHarness) markStowed(t *rapid.T) {
	legs := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) StowLeg {
		return StowLeg{StockUnitID: rapid.SampledFrom([]string{"su-1", "su-2"}).Draw(t, "unit"), BinID: "B-1-1", Quantity: shared.Quantity(rapid.IntRange(1, 9).Draw(t, "legQty"))}
	}), 0, 3).Draw(t, "legs")
	h.step++
	at := h.at.Add(time.Duration(h.step) * time.Minute)
	var want error
	switch {
	case h.m.state == ReceiptStowed:
		want = ErrReceiptAlreadyStowed
	case len(legs) == 0:
		want = ErrStowLegsRequired
	}
	err := h.r.MarkStowed(legs, at)
	switch {
	case want != nil && !errors.Is(err, want):
		t.Fatalf("markStowed(%d legs) on %s: got %v, want %v", len(legs), h.m.state, err, want)
	case want == nil && err != nil:
		t.Fatalf("markStowed(%d legs) on %s: %v", len(legs), h.m.state, err)
	case want == nil:
		h.m = receiptModel{state: ReceiptStowed, legs: legs, stowedAt: at}
	}
	h.check(t)
}

func (h *receiptHarness) check(t *rapid.T) {
	r, m := h.r, h.m
	if r.State() != m.state || !slices.Equal(r.StowLegs(), m.legs) || !r.StowedAt().Equal(m.stowedAt) {
		t.Fatalf("receipt state=%s legs=%v at=%v, model %+v", r.State(), r.StowLegs(), r.StowedAt(), m)
	}
	v := h.received - h.expected
	if r.Variance() != v || r.IsOver() != (v > 0) || r.IsShort() != (v < 0) {
		t.Fatalf("variance=%d over=%v short=%v, want %d", r.Variance(), r.IsOver(), r.IsShort(), v)
	}
	back, err := RehydrateReceipt(r.TransferID(), r.TransferLineID(), r.DestinationSiteID(), r.SKU(), r.ReservationID(),
		r.ExpectedQuantity(), r.ReceivedQuantity(), r.Variance(), r.State(), r.StowLegsRaw(), r.StagedAt(), r.StowedAt())
	if err != nil || back.State() != r.State() || back.Variance() != r.Variance() || !slices.Equal(back.StowLegs(), r.StowLegs()) ||
		!back.StowedAt().Equal(r.StowedAt()) || !back.StagedAt().Equal(r.StagedAt()) || !back.IsReplayOf(r.TransferID(), r.DestinationSiteID(), r.SKU(), r.ReceivedQuantity()) {
		t.Fatalf("rehydrate round trip: %v %+v vs %+v", err, back, *r)
	}
}

func runReceiptModel(t *rapid.T, cov *modelCoverage) {
	expected := rapid.IntRange(1, 20).Draw(t, "expected")
	received := rapid.IntRange(1, 20).Draw(t, "received")
	at := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	r, err := NewStagedReceipt("tr-1", "tl-1", "DC2", "SKU-1", "res-1", shared.Quantity(expected), shared.Quantity(received), at)
	if err != nil {
		t.Fatalf("new receipt: %v", err)
	}
	h := &receiptHarness{r: r, m: receiptModel{state: ReceiptStaged}, expected: expected, received: received, at: at}
	cov.repeat(t, map[string]func(*rapid.T){"markStowed": h.markStowed}, h.check, func() string { return string(h.m.state) })
}

// TestTransferReceiptModelProp drives a staged receipt through random MarkStowed calls
// (no legs, a second stow) and checks state, legs and variance against the model.
func TestTransferReceiptModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runReceiptModel(t, nil) })
}

func TestTransferReceiptModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runReceiptModel(t, cov) })
	cov.require(t, string(ReceiptStowed))
}

// transferCmd is the identity of one transfer saga command, as the replay checks see it.
type transferCmd struct {
	transferID, lineID, reservationID, reason string
	site                                      shared.SiteID
	sku                                       shared.SKU
	qty                                       shared.Quantity
}

func drawTransferCmd(t *rapid.T) transferCmd {
	pick := func(label string, opts ...string) string { return rapid.SampledFrom(opts).Draw(t, label) }
	return transferCmd{
		transferID: pick("transfer", "tr-1", "tr-2"), lineID: pick("line", "tl-1", "tl-2"),
		reservationID: pick("reservation", "res-1", "res-2"), reason: pick("reason", "", "CANCELLED"),
		site: shared.SiteID(pick("site", "DC1", "DC2")), sku: shared.SKU(pick("sku", "SKU-1", "SKU-2")),
		qty: shared.Quantity(rapid.IntRange(1, 3).Draw(t, "qty")),
	}
}

// TestTransferReplayProp: each saga record is a replay of exactly the command that made
// it. A redelivered identical command matches; a command that differs in any field the
// record compares does not (postcondition + metamorphic relation).
func TestTransferReplayProp(t *testing.T) {
	at := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	rapid.Check(t, func(t *rapid.T) {
		a, b := drawTransferCmd(t), drawTransferCmd(t)
		alloc, err := NewAllocated(a.transferID, a.lineID, a.site, a.sku, a.qty, a.reservationID, at)
		if err != nil {
			t.Fatalf("allocated: %v", err)
		}
		rel, err := NewRelease(a.transferID, a.lineID, a.reservationID, a.site, a.sku, a.qty, ReleaseOutcomeReleased, a.reason, at)
		if err != nil {
			t.Fatalf("release: %v", err)
		}
		rcpt, err := NewStagedReceipt(a.transferID, a.lineID, a.site, a.sku, a.reservationID, a.qty, a.qty, at)
		if err != nil {
			t.Fatalf("receipt: %v", err)
		}
		exc, err := NewException(a.transferID, a.lineID, a.site, a.sku, a.qty, "OVER_RECEIPT", "", at)
		if err != nil {
			t.Fatalf("exception: %v", err)
		}
		same := func(fields ...bool) bool { return !slices.Contains(fields, false) }
		sameAlloc := same(a.transferID == b.transferID, a.lineID == b.lineID, a.site == b.site, a.sku == b.sku, a.qty == b.qty)
		checks := []struct {
			name      string
			got, want bool
		}{
			{"allocation", alloc.IsReplayOf(b.transferID, b.lineID, b.site, b.sku, b.qty), sameAlloc},
			{"release", rel.IsReplayOf(b.transferID, b.lineID, b.reservationID, b.site, b.sku, b.qty, b.reason), sameAlloc && same(a.reservationID == b.reservationID, a.reason == b.reason)},
			{"receipt", rcpt.IsReplayOf(b.transferID, b.site, b.sku, b.qty), same(a.transferID == b.transferID, a.site == b.site, a.sku == b.sku, a.qty == b.qty)},
			{"exception", exc.Matches(b.lineID, b.site, b.sku, b.qty), same(a.lineID == b.lineID, a.site == b.site, a.sku == b.sku, a.qty == b.qty)},
		}
		for _, c := range checks {
			if c.got != c.want {
				t.Fatalf("%s replay of %+v by %+v = %v, want %v", c.name, a, b, c.got, c.want)
			}
		}
	})
}
