package container

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// containerModel is the oracle for a sealed-case Container (ADR 0045): SEALED until it is
// broken (OPEN, its eaches go loose) or emptied whole (EMPTY); an OPEN case is decanted to
// EMPTY. A site, once recorded, never changes; an EMPTY container sits in no bin.
type containerModel struct {
	state  State
	site   shared.SiteID
	bin    shared.BinId
	unitID string
}

type containerHarness struct {
	c   *Container
	m   containerModel
	qty int
}

var (
	containerBins  = []shared.BinId{"A-1-1", "B-2-2"}
	containerSites = []shared.SiteID{"", "DC1", "DC2"}
)

func (h *containerHarness) expect(t *rapid.T, name string, got, want error, apply func()) {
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

func (h *containerHarness) sealedErr() error {
	if h.m.state != StateSealed {
		return ErrContainerNotSealed
	}
	return nil
}

// stow draws only real bins: the use case hands Stow a parsed BinId, never "".
func (h *containerHarness) stow(t *rapid.T) {
	bin := rapid.SampledFrom(containerBins).Draw(t, "bin")
	site := rapid.SampledFrom(containerSites).Draw(t, "site")
	unitID := rapid.SampledFrom([]string{"su-1", "su-2"}).Draw(t, "unitID")
	want := h.sealedErr()
	if want == nil && (site == "" || (h.m.site != "" && h.m.site != site)) {
		want = ErrContainerNotAtSite
	}
	h.expect(t, "stow", h.c.Stow(bin, site, unitID), want, func() { h.m.site, h.m.bin, h.m.unitID = site, bin, unitID })
}

func (h *containerHarness) breakCase(t *rapid.T) {
	produced := rapid.SampledFrom([]int{h.qty, h.qty - 1, h.qty + 1, 0}).Draw(t, "produced")
	want := h.sealedErr()
	switch {
	case want != nil:
	case h.m.bin == "":
		want = ErrContainerNotStowed
	case produced != h.qty:
		want = ErrBreakNotConserving
	}
	h.expect(t, "break", h.c.Break(shared.Quantity(produced)), want, func() { h.m.state = StateOpen })
}

func (h *containerHarness) decant(t *rapid.T) {
	var want error
	if h.m.state != StateOpen {
		want = ErrContainerNotOpen
	}
	h.expect(t, "decant", h.c.Decant(), want, func() { h.m.state, h.m.bin = StateEmpty, "" })
}

func (h *containerHarness) emptyWhole(t *rapid.T) {
	h.expect(t, "emptyWhole", h.c.EmptyWhole(), h.sealedErr(), func() { h.m.state, h.m.bin = StateEmpty, "" })
}

// check: the model matches, the case contents never change, an EMPTY container is in no
// bin, and the snapshot a repository writes rehydrates to the same container.
func (h *containerHarness) check(t *rapid.T) {
	c := h.c
	if c.State() != h.m.state || c.SiteID() != h.m.site || c.BinID() != h.m.bin || c.StockUnitID() != h.m.unitID {
		t.Fatalf("container state=%s site=%s bin=%s unit=%s, model %+v", c.State(), c.SiteID(), c.BinID(), c.StockUnitID(), h.m)
	}
	if c.Quantity().Int() != h.qty || c.UnitsPerPack() != h.qty || c.Version() != 1 {
		t.Fatalf("contents changed: qty=%d upp=%d version=%d", c.Quantity(), c.UnitsPerPack(), c.Version())
	}
	if c.State() == StateEmpty && c.BinID() != "" {
		t.Fatalf("EMPTY container still in bin %s", c.BinID())
	}
	back := Rehydrate(Snapshot{
		LPN: c.LPN(), SKU: c.SKU(), GTIN: c.GTIN(), UnitsPerPack: c.UnitsPerPack(), Quantity: c.Quantity(), OwnerRef: c.OwnerRef(),
		SiteID: c.SiteID(), BinID: c.BinID(), State: c.State(), Lot: c.Lot(), Expiry: c.Expiry(), StockUnitID: c.StockUnitID(),
		ReceiptID: c.ReceiptID(), LineNo: c.LineNo(), Version: c.Version(),
	})
	if *back != *c {
		t.Fatalf("rehydrate round trip: %+v != %+v", *back, *c)
	}
}

func containerState(m containerModel) string {
	if m.state == StateSealed && m.bin != "" {
		return "SEALED_STOWED"
	}
	return string(m.state)
}

func runContainerModel(t *rapid.T, cov *modelCoverage) {
	qty := rapid.IntRange(1, 48).Draw(t, "unitsPerPack")
	c, err := Register(RegisterSpec{LPN: "CASE-1", SKU: "SKU-1", GTIN: "00012345678905", UnitsPerPack: qty, Quantity: qty, ReceiptID: "rcpt-1", LineNo: 1})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	h := &containerHarness{c: c, m: containerModel{state: StateSealed}, qty: qty}
	cov.repeat(t, map[string]func(*rapid.T){"stow": h.stow, "break": h.breakCase, "decant": h.decant, "emptyWhole": h.emptyWhole},
		h.check, func() string { return containerState(h.m) })
}

// TestContainerModelProp drives a sealed case through random Stow / Break / Decant /
// EmptyWhole calls, legal and illegal for the current state.
func TestContainerModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runContainerModel(t, nil) })
}

func TestContainerModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runContainerModel(t, cov) })
	cov.require(t, "SEALED_STOWED", string(StateOpen), string(StateEmpty))
}

// toteHarness models a Tote (ADR 0054): placed in a bin at a site; it may move between
// bins but never between sites.
type toteHarness struct {
	tote *Tote
	site shared.SiteID
	bin  shared.BinId
}

func (h *toteHarness) placeIn(t *rapid.T) {
	bin := rapid.SampledFrom(append([]shared.BinId{""}, containerBins...)).Draw(t, "bin")
	site := rapid.SampledFrom(containerSites).Draw(t, "site")
	var want error
	switch {
	case bin == "":
		want = shared.ErrEmptyBinID
	case site == "" || (h.site != "" && h.site != site):
		want = ErrContainerNotAtSite
	}
	err := h.tote.PlaceIn(bin, site)
	switch {
	case want != nil && !errors.Is(err, want):
		t.Fatalf("placeIn(%q, %q): got %v, want %v", bin, site, err, want)
	case want == nil && err != nil:
		t.Fatalf("placeIn(%q, %q): %v", bin, site, err)
	case want == nil:
		h.site, h.bin = site, bin
	}
	h.check(t)
}

func (h *toteHarness) check(t *rapid.T) {
	if h.tote.SiteID() != h.site || h.tote.BinID() != h.bin || h.tote.IsPlaced() != (h.bin != "") || h.tote.Version() != 1 {
		t.Fatalf("tote %+v, model site=%s bin=%s", h.tote.Snapshot(), h.site, h.bin)
	}
	if back := RehydrateTote(h.tote.Snapshot()); *back != *h.tote {
		t.Fatalf("snapshot round trip: %+v != %+v", *back, *h.tote)
	}
}

func runToteModel(t *rapid.T, cov *modelCoverage) {
	tote, err := RegisterTote("TOTE-1")
	if err != nil {
		t.Fatalf("register tote: %v", err)
	}
	h := &toteHarness{tote: tote}
	cov.repeat(t, map[string]func(*rapid.T){"placeIn": h.placeIn}, h.check, func() string {
		if h.bin == "" {
			return "UNPLACED"
		}
		return "PLACED"
	})
}

// TestToteModelProp drives a tote through random PlaceIn calls, including the empty bin
// and a site other than the recorded one.
func TestToteModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runToteModel(t, nil) })
}

func TestToteModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runToteModel(t, cov) })
	cov.require(t, "PLACED")
}

// TestLPNShapeProp compares ValidLPN with a naive scan of the documented shape: 1 to 64
// characters of [A-Za-z0-9._-].
func TestLPNShapeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		lpn := rapid.OneOf(rapid.StringMatching(`[A-Za-z0-9._-]{0,70}`), rapid.String()).Draw(t, "lpn")
		want := len(lpn) >= 1 && len(lpn) <= 64 && strings.Trim(lpn, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-") == ""
		if got := ValidLPN(lpn); got != want {
			t.Fatalf("ValidLPN(%q) = %v, want %v", lpn, got, want)
		}
		_, err := RegisterTote(lpn)
		if (err == nil) != want || (err != nil && !errors.Is(err, ErrInvalidLPN)) {
			t.Fatalf("RegisterTote(%q) = %v, want valid=%v", lpn, err, want)
		}
	})
}

// handlingOracle is the documented reading of a bin's handling unit: EACH, CASE or
// PALLET in any ASCII letter case, anything else unknown.
func handlingOracle(v string) HandlingUnit {
	if !isASCII(v) {
		return HandlingUnknown
	}
	for _, h := range []HandlingUnit{HandlingEach, HandlingCase, HandlingPallet} {
		if strings.EqualFold(v, string(h)) {
			return h
		}
	}
	return HandlingUnknown
}

func isASCII(v string) bool {
	for i := 0; i < len(v); i++ {
		if v[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// checkHandlingUnit: the parse agrees with the oracle and a bin accepts exactly one of
// sealed cases or loose eaches.
func checkHandlingUnit(v string) (string, bool) {
	got := ParseHandlingUnit(v)
	if got != handlingOracle(v) {
		return "parse disagrees with the oracle", false
	}
	if got.AcceptsSealedCase() == got.AcceptsLoose() {
		return "accepts both or neither of sealed and loose", false
	}
	return "", true
}

func TestHandlingUnitProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		v := rapid.OneOf(rapid.SampledFrom([]string{"each", "Case", "PALLET", "pallet ", "ſase", ""}), rapid.StringMatching(`[A-Za-z]{0,7}`), rapid.String()).Draw(t, "v")
		if why, ok := checkHandlingUnit(v); !ok {
			t.Fatalf("ParseHandlingUnit(%q) = %q: %s", v, ParseHandlingUnit(v), why)
		}
	})
}

// FuzzParseHandlingUnit: any bytes from the facility layout parse to a legal handling
// unit that agrees with the oracle and never panics.
func FuzzParseHandlingUnit(f *testing.F) {
	for _, s := range []string{"EACH", "case", "Pallet", "", "PALLETS", "ſase", "\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, v string) {
		if why, ok := checkHandlingUnit(v); !ok {
			t.Fatalf("ParseHandlingUnit(%q) = %q: %s", v, ParseHandlingUnit(v), why)
		}
	})
}
