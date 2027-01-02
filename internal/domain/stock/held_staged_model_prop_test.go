package stock

import (
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// heldModel is the oracle for a HeldUnit (ADR 0052): HELD until a final disposition
// (RELEASE, RETURN_TO_VENDOR, SCRAP) removes it; REWORK keeps it HELD under a new reason
// and counts the rework.
type heldModel struct {
	state       State
	reason      HoldReason
	disposition Disposition
	reworks     int
	decidedAt   time.Time
}

type heldHarness struct {
	h    *HeldUnit
	m    heldModel
	at   time.Time
	step int
}

var (
	heldDispositions = []Disposition{DispositionRelease, DispositionReturnToVendor, DispositionScrap, DispositionRework, "", "BOGUS"}
	heldReasons      = []HoldReason{"", ReasonDamaged, ReasonQCPending, ReasonSuspect, ReasonOther, "LOST"}
)

func validDisposition(d Disposition) bool {
	return slices.Contains(heldDispositions[:4], d)
}

func validReason(r HoldReason) bool { return slices.Contains(heldReasons[1:5], r) }

func (hh *heldHarness) decideErr(d Disposition, reason HoldReason) error {
	switch {
	case hh.m.state != StateHeld:
		return ErrHeldUnitClosed
	case !validDisposition(d):
		return ErrInvalidDisposition
	case d == DispositionRework && reason != "" && !validReason(reason):
		return ErrInvalidHoldReason
	}
	return nil
}

func (hh *heldHarness) decide(t *rapid.T) {
	d := rapid.SampledFrom(heldDispositions).Draw(t, "disposition")
	reason := rapid.SampledFrom(heldReasons).Draw(t, "reason")
	hh.step++
	at := hh.at.Add(time.Duration(hh.step) * time.Hour)
	want := hh.decideErr(d, reason)
	err := hh.h.Decide(d, reason, at)
	if want != nil {
		if !errors.Is(err, want) {
			t.Fatalf("decide(%q, %q): got %v, want %v (model %+v)", d, reason, err, want, hh.m)
		}
		hh.check(t)
		return
	}
	if err != nil {
		t.Fatalf("decide(%q, %q): unexpected %v (model %+v)", d, reason, err, hh.m)
	}
	hh.m.disposition, hh.m.decidedAt = d, at
	if d == DispositionRework {
		hh.m.reason = cmpOr(reason, ReasonOther)
		hh.m.reworks++
	} else {
		hh.m.state = StateRemoved
	}
	hh.check(t)
}

func cmpOr(r, fallback HoldReason) HoldReason {
	if r == "" {
		return fallback
	}
	return r
}

// reserve: held stock is never usable, whatever the quantity.
func (hh *heldHarness) reserve(t *rapid.T) {
	q := rapid.IntRange(0, 10).Draw(t, "q")
	if err := hh.h.Reserve(shared.Quantity(q)); !errors.Is(err, ErrUnitHeld) {
		t.Fatalf("reserve(%d) on a held unit: %v, want ErrUnitHeld", q, err)
	}
	if hh.h.Usable() != 0 {
		t.Fatalf("held unit usable %d", hh.h.Usable())
	}
	hh.check(t)
}

// withLPNs returns a tagged copy and leaves the original untouched.
func (hh *heldHarness) withLPNs(t *rapid.T) {
	lpns := rapid.SliceOfN(rapid.SampledFrom([]string{"LPN-1", "LPN-2"}), 0, 3).Draw(t, "lpns")
	before := hh.h.LPNs()
	c := hh.h.WithLPNs(lpns)
	if !slices.Equal(c.LPNs(), lpns) || c.State() != hh.h.State() || c.ID() != hh.h.ID() {
		t.Fatalf("WithLPNs copy %+v", *c)
	}
	if !slices.Equal(hh.h.LPNs(), before) {
		t.Fatalf("WithLPNs changed the original: %v -> %v", before, hh.h.LPNs())
	}
	hh.check(t)
}

func (hh *heldHarness) check(t *rapid.T) {
	h, m := hh.h, hh.m
	if h.State() != m.state || h.Reason() != m.reason || h.Disposition() != m.disposition || h.ReworkCount() != m.reworks || !h.DecidedAt().Equal(m.decidedAt) {
		t.Fatalf("held state=%s reason=%s disposition=%s reworks=%d at=%v, model %+v", h.State(), h.Reason(), h.Disposition(), h.ReworkCount(), h.DecidedAt(), m)
	}
	if h.Version() != 1 || h.Quantity() != 7 || h.SKU() != "SKU-1" || h.LineNo() != 2 {
		t.Fatalf("held source changed: %+v", *h)
	}
	heldRoundTrip(t, h)
}

// heldRoundTrip: the record a repository writes rehydrates to the same held unit.
func heldRoundTrip(t *rapid.T, h *HeldUnit) {
	back := RehydrateHeldUnit(HeldRecord{
		ID: h.ID(), Reason: h.Reason(), State: h.State(), Disposition: h.Disposition(), DecidedAt: h.DecidedAt(),
		HeldAt: h.HeldAt(), ReworkCount: h.ReworkCount(), Version: h.Version(), LPNs: h.LPNs(),
		Source: HeldSource{ReceiptID: h.ReceiptID(), ASNNumber: h.ASNNumber(), LineNo: h.LineNo(), SKU: h.SKU(), Quantity: h.Quantity(), OwnerRef: h.OwnerRef(), SSCC: h.SSCC()},
	})
	if back.State() != h.State() || back.Reason() != h.Reason() || back.ReworkCount() != h.ReworkCount() || back.Disposition() != h.Disposition() || back.SSCC() != h.SSCC() || back.ASNNumber() != h.ASNNumber() {
		t.Fatalf("rehydrate round trip: %+v != %+v", *back, *h)
	}
}

func heldState(m heldModel) string {
	if m.state == StateHeld && m.reworks > 0 {
		return "HELD_REWORKED"
	}
	return string(m.state)
}

func runHeldUnitModel(t *rapid.T, cov *modelCoverage) {
	at := time.Date(2026, 4, 1, 9, 0, 0, 0, time.UTC)
	reason := rapid.SampledFrom(heldReasons[1:5]).Draw(t, "initialReason")
	src := HeldSource{ReceiptID: "rcpt-1", ASNNumber: "ASN-1", LineNo: 2, SKU: "SKU-1", Quantity: 7, OwnerRef: "seller-1", SSCC: "00012345600000000001"}
	h, err := NewHeldUnit("held-1", src, reason, at)
	if err != nil {
		t.Fatalf("new held unit: %v", err)
	}
	hh := &heldHarness{h: h, m: heldModel{state: StateHeld, reason: reason}, at: at}
	cov.repeat(t, map[string]func(*rapid.T){"decide": hh.decide, "reserve": hh.reserve, "withLPNs": hh.withLPNs},
		hh.check, func() string { return heldState(hh.m) })
}

// TestHeldUnitModelProp drives a held unit through random Decide calls (valid and invalid
// dispositions and reasons) and checks the result against the model.
func TestHeldUnitModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runHeldUnitModel(t, nil) })
}

func TestHeldUnitModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runHeldUnitModel(t, cov) })
	cov.require(t, "HELD_REWORKED", string(StateRemoved))
}

// stagedHarness models the staged-stock ledger row (ADR 0058) as one non-negative int:
// a receipt adds, a stow or a hold takes what is there and reports the rest.
type stagedHarness struct {
	s *StagedStock
	q int
}

// drawStagedN draws counts that include the invalid 0 and -1 and the overflow edge.
func drawStagedN(t *rapid.T, label string) int {
	return rapid.OneOf(rapid.IntRange(-1, 12), rapid.SampledFrom([]int{math.MaxInt64, math.MaxInt64 - 1})).Draw(t, label)
}

func (sh *stagedHarness) receive(t *rapid.T) {
	n := drawStagedN(t, "n")
	var want error
	switch {
	case n < 1:
		want = shared.ErrZeroQuantity
	case n > math.MaxInt64-sh.q:
		want = ErrStagedQuantityOverflow
	}
	lot := rapid.SampledFrom([]LotDate{{}, {lot: "A", expiresOn: "2027-01-01"}, {lot: "B"}}).Draw(t, "lot")
	err := sh.s.ReceiveDated(n, lot)
	switch {
	case want != nil && !errors.Is(err, want):
		t.Fatalf("receive(%d) at %d: got %v, want %v", n, sh.q, err, want)
	case want == nil && err != nil:
		t.Fatalf("receive(%d) at %d: %v", n, sh.q, err)
	case want == nil:
		sh.q += n
	}
	sh.check(t)
}

// take checks Stow and Hold, which share one contract: taken = min(n, staged), the rest
// is reported back, 0 or a negative count is refused.
func (sh *stagedHarness) take(t *rapid.T, name string, op func(int) (int, int, error)) {
	n := drawStagedN(t, "n")
	taken, rest, err := op(n)
	if n < 1 {
		if !errors.Is(err, shared.ErrZeroQuantity) || taken != 0 {
			t.Fatalf("%s(%d): taken=%d err=%v, want 0 and ErrZeroQuantity", name, n, taken, err)
		}
		sh.check(t)
		return
	}
	want := min(n, sh.q)
	if err != nil || taken != want || rest != n-want {
		t.Fatalf("%s(%d) at %d: taken=%d rest=%d err=%v, want %d and %d", name, n, sh.q, taken, rest, err, want, n-want)
	}
	sh.q -= want
	sh.check(t)
}

func (sh *stagedHarness) stow(t *rapid.T) { sh.take(t, "stow", sh.s.Stow) }
func (sh *stagedHarness) hold(t *rapid.T) { sh.take(t, "hold", sh.s.Hold) }

func (sh *stagedHarness) check(t *rapid.T) {
	if sh.s.Quantity() != sh.q || sh.s.Quantity() < 0 {
		t.Fatalf("staged %d, model %d", sh.s.Quantity(), sh.q)
	}
	dated := 0
	for _, l := range sh.s.Lots() {
		if l.Quantity < 1 {
			t.Fatalf("empty lot kept: %+v", sh.s.Lots())
		}
		dated += l.Quantity
	}
	if dated > sh.q {
		t.Fatalf("lots hold %d of %d staged", dated, sh.q)
	}
	back, err := RehydrateStagedStock(sh.s.SKU(), sh.s.OwnerRef(), sh.s.Quantity(), sh.s.Lots()...)
	if err != nil || back.SKU() != sh.s.SKU() || back.OwnerRef() != sh.s.OwnerRef() || back.Quantity() != sh.s.Quantity() || !slices.Equal(back.Lots(), sh.s.Lots()) {
		t.Fatalf("rehydrate round trip: %v %+v != %+v", err, back, *sh.s)
	}
}

func stagedState(q int) string {
	switch q {
	case 0:
		return "EMPTY"
	case math.MaxInt64:
		return "FULL"
	}
	return "STAGED"
}

func runStagedStockModel(t *rapid.T, cov *modelCoverage) {
	s := NewStagedStock("SKU-1", rapid.SampledFrom([]shared.OwnerRef{"", "seller-1"}).Draw(t, "owner"))
	sh := &stagedHarness{s: s}
	cov.repeat(t, map[string]func(*rapid.T){"receive": sh.receive, "stow": sh.stow, "hold": sh.hold},
		sh.check, func() string { return stagedState(sh.q) })
}

// TestStagedStockModelProp drives the staged ledger through random Receive / Stow / Hold
// calls, including 0, negative and overflowing counts.
func TestStagedStockModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runStagedStockModel(t, nil) })
}

func TestStagedStockModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runStagedStockModel(t, cov) })
	cov.require(t, "STAGED", "FULL", "EMPTY")
}
