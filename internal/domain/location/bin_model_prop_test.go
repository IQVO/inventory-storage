package location

import (
	"errors"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// binModel is the oracle for a Bin: two counters with 0 <= occupied <= capacity.
type binModel struct{ capacity, occupied int }

type binHarness struct {
	b    *Bin
	m    binModel
	site shared.SiteID
}

var binSiteQueries = []shared.SiteID{"", "DC1", "DC9"}

func (h *binHarness) expect(t *rapid.T, name string, got, want error, apply func()) {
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

// drawBinQty draws around the interesting edges: non-positive, exactly what is free or
// occupied, one more.
func (h *binHarness) drawBinQty(t *rapid.T) int {
	free := h.m.capacity - h.m.occupied
	return rapid.OneOf(rapid.SampledFrom([]int{-1, 0, 1, free, free + 1, h.m.occupied, h.m.occupied + 1}), rapid.IntRange(1, 40)).Draw(t, "q")
}

func (h *binHarness) occupy(t *rapid.T) {
	q := h.drawBinQty(t)
	var want error
	switch {
	case q <= 0:
		want = shared.ErrZeroQuantity
	case h.m.occupied+q > h.m.capacity:
		want = ErrBinFull
	}
	h.expect(t, "occupy", h.b.Occupy(shared.Quantity(q)), want, func() { h.m.occupied += q })
}

func (h *binHarness) release(t *rapid.T) {
	q := h.drawBinQty(t)
	var want error
	switch {
	case q <= 0:
		want = shared.ErrZeroQuantity
	case q > h.m.occupied:
		want = ErrReleaseExceedsOccupancy
	}
	h.expect(t, "release", h.b.Release(shared.Quantity(q)), want, func() { h.m.occupied -= q })
}

func (h *binHarness) resize(t *rapid.T) {
	c := rapid.OneOf(rapid.SampledFrom([]int{-1, 0, h.m.occupied, h.m.occupied - 1, h.m.occupied + 1}), rapid.IntRange(1, 40)).Draw(t, "capacity")
	var want error
	switch {
	case c <= 0:
		want = ErrInvalidCapacity
	case h.m.occupied > c:
		want = ErrCapacityBelowOccupancy
	}
	h.expect(t, "resize", h.b.Resize(shared.Quantity(c)), want, func() { h.m.capacity = c })
}

// effectiveSite is the documented site of a bin: the recorded one, else the first
// segment of a 7-segment location code with no empty segment, else none.
func effectiveSite(recorded shared.SiteID, id shared.BinId) shared.SiteID {
	if recorded != "" {
		return recorded
	}
	parts := strings.Split(string(id), "-")
	if len(parts) != 7 || strings.Contains("-"+string(id)+"-", "--") {
		return ""
	}
	return shared.SiteID(parts[0])
}

func (h *binHarness) observe(t *rapid.T) {
	site := rapid.SampledFrom(binSiteQueries).Draw(t, "site")
	eff := effectiveSite(h.site, h.b.ID())
	if h.b.EffectiveSite() != eff {
		t.Fatalf("EffectiveSite(%s, recorded %q) = %q, want %q", h.b.ID(), h.site, h.b.EffectiveSite(), eff)
	}
	if got, want := h.b.BelongsToSite(site), site != "" && eff == site; got != want {
		t.Fatalf("BelongsToSite(%q) = %v, want %v", site, got, want)
	}
	if got, want := h.b.IsAtSite(site), site != "" && h.site == site; got != want {
		t.Fatalf("IsAtSite(%q) = %v, want %v", site, got, want)
	}
	h.check(t)
}

func (h *binHarness) check(t *rapid.T) {
	b, m := h.b, h.m
	if b.Capacity().Int() != m.capacity || b.Occupied().Int() != m.occupied || b.SiteID() != h.site || b.Version() != 1 {
		t.Fatalf("bin cap=%d occ=%d site=%q v=%d, model %+v site %q", b.Capacity(), b.Occupied(), b.SiteID(), b.Version(), m, h.site)
	}
	if m.occupied < 0 || m.occupied > m.capacity {
		t.Fatalf("occupied %d outside 0..%d", m.occupied, m.capacity)
	}
	if b.Available().Int() != m.capacity-m.occupied || b.IsFull() != (m.occupied >= m.capacity) {
		t.Fatalf("available=%d full=%v, model %+v", b.Available(), b.IsFull(), m)
	}
	if back := RehydrateBinAtSite(b.ID(), b.Capacity(), b.Occupied(), b.SiteID(), b.Version()); *back != *b {
		t.Fatalf("rehydrate round trip: %+v != %+v", *back, *b)
	}
}

func binState(m binModel) string {
	switch m.occupied {
	case 0:
		return "EMPTY"
	case m.capacity:
		return "FULL"
	}
	return "PARTIAL"
}

func runBinModel(t *rapid.T, cov *modelCoverage) {
	id := rapid.SampledFrom([]shared.BinId{"DC1-A-01-02-03-04-05", "DC1--01-02-03-04-05", "A-1-1", "DC9-A-01-02-03-04-05-06"}).Draw(t, "id")
	capacity := rapid.IntRange(1, 30).Draw(t, "capacity")
	b, err := NewBin(id, shared.Quantity(capacity))
	if err != nil {
		t.Fatalf("new bin: %v", err)
	}
	site := rapid.SampledFrom(binSiteQueries).Draw(t, "recordedSite")
	if site != "" {
		b = RehydrateBinAtSite(b.ID(), b.Capacity(), b.Occupied(), site, b.Version())
	}
	h := &binHarness{b: b, m: binModel{capacity: capacity}, site: site}
	cov.repeat(t, map[string]func(*rapid.T){"occupy": h.occupy, "release": h.release, "resize": h.resize, "observe": h.observe},
		h.check, func() string { return binState(h.m) })
}

// TestBinModelProp drives a bin through random Occupy / Release / Resize calls around the
// capacity and occupancy edges and checks every result against the two-counter model.
func TestBinModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runBinModel(t, nil) })
}

func TestBinModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runBinModel(t, cov) })
	cov.require(t, "PARTIAL", "FULL", "EMPTY")
}
