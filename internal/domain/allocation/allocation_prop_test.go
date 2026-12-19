package allocation

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

var propBins = []shared.BinId{"F-1", "F-2", "R-1", "R-2", "R-3"}

// drawUnits draws a SKU's units over forward (F-*) and reserve (R-*) bins, some in a
// tote, some partly reserved, with unique ids.
func drawUnits(t *rapid.T) []*stock.StockUnit {
	n := rapid.IntRange(0, 8).Draw(t, "n")
	units := make([]*stock.StockUnit, 0, n)
	for i := range n {
		bin := rapid.SampledFrom(propBins).Draw(t, "bin")
		qty := rapid.IntRange(1, 12).Draw(t, "qty")
		lpn := rapid.SampledFrom([]string{"", "", "TOTE-1"}).Draw(t, "lpn")
		u, err := stock.NewLooseUnit(fmt.Sprintf("u%02d", i), "SKU-1", bin, shared.Quantity(qty), "DC1", "")
		if err != nil {
			t.Fatalf("unit: %v", err)
		}
		if r := rapid.IntRange(0, qty).Draw(t, "reserved"); r > 0 {
			if err := u.Reserve(shared.Quantity(r)); err != nil {
				t.Fatalf("reserve: %v", err)
			}
		}
		units = append(units, u.WithContainer(lpn))
	}
	return units
}

func propIDs(units []*stock.StockUnit) []string {
	out := make([]string, 0, len(units))
	for _, u := range units {
		out = append(out, u.ID())
	}
	return out
}

func sortedIDs(units []*stock.StockUnit) []string {
	ids := propIDs(units)
	slices.Sort(ids)
	return ids
}

var propFaces = NewForwardFaces("F-1", "F-2")

// TestOrderProp: Order is a permutation of its input, does not depend on the input
// order, puts every forward-face unit before every reserve unit and, within one role,
// draws the smaller usable quantity first (ADR 0050).
func TestOrderProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		units := drawUnits(t)
		got := Order(units, propFaces)
		if !slices.Equal(sortedIDs(got), sortedIDs(units)) {
			t.Fatalf("not a permutation: %v of %v", propIDs(got), propIDs(units))
		}
		shuffled := slices.Clone(units)
		perm := rapid.Permutation(shuffled).Draw(t, "perm")
		if !slices.Equal(propIDs(Order(perm, propFaces)), propIDs(got)) {
			t.Fatalf("order depends on input order: %v vs %v", propIDs(Order(perm, propFaces)), propIDs(got))
		}
		for i := 1; i < len(got); i++ {
			a, b := got[i-1], got[i]
			ra, rb := propFaces.RoleOf(a.BinID()), propFaces.RoleOf(b.BinID())
			if ra == RoleReserve && rb == RoleForward {
				t.Fatalf("reserve %s before forward %s", a.ID(), b.ID())
			}
			if ra == rb && a.Usable() > b.Usable() {
				t.Fatalf("%s (usable %d) before %s (usable %d)", a.ID(), a.Usable(), b.ID(), b.Usable())
			}
		}
	})
}

// TestOrderForProp: OrderFor is Order with at most one unit moved. When the forward
// faces cover qty it is exactly Order; otherwise the only change is that the first
// container unit after the forward prefix that covers the remainder alone is drawn
// right after the forward prefix.
func TestOrderForProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		units := drawUnits(t)
		qty := shared.Quantity(rapid.IntRange(0, 40).Draw(t, "want"))
		base, got := Order(units, propFaces), OrderFor(units, propFaces, qty)
		split, forward := 0, 0
		for split < len(base) && propFaces.RoleOf(base[split].BinID()) == RoleForward {
			forward += base[split].Usable().Int()
			split++
		}
		want := slices.Clone(base)
		if qty.Int() > forward {
			for i := split; i < len(base); i++ {
				if base[i].InContainer() && base[i].Usable().Int() >= qty.Int()-forward {
					want = slices.Concat(base[:split], base[i:i+1], base[split:i], base[i+1:])
					break
				}
			}
		}
		if !slices.Equal(propIDs(got), propIDs(want)) {
			t.Fatalf("OrderFor(%d) = %v, want %v (forward %d over %d units)", qty, propIDs(got), propIDs(want), forward, split)
		}
	})
}

// TestSiteMapSupersedesProp: Supersedes is a strict order on (approvedAt, planID):
// irreflexive, and of two maps with different keys exactly one supersedes the other.
// NewSiteMap stores approvedAt in UTC at microsecond precision, idempotently.
func TestSiteMapSupersedesProp(t *testing.T) {
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	rapid.Check(t, func(t *rapid.T) {
		draw := func(label string) SiteMap {
			at := base.Add(time.Duration(rapid.Int64Range(0, 3000).Draw(t, label+"At")) * time.Nanosecond)
			m, err := NewSiteMap("DC1", rapid.SampledFrom([]string{"p1", "p2"}).Draw(t, label+"Plan"), at.In(time.FixedZone("X", 3600)), nil)
			if err != nil {
				t.Fatalf("site map: %v", err)
			}
			return m
		}
		a, b := draw("a"), draw("b")
		if a.Supersedes(a.PlanID, a.ApprovedAt) {
			t.Fatalf("%+v supersedes itself", a)
		}
		ab, ba := a.Supersedes(b.PlanID, b.ApprovedAt), b.Supersedes(a.PlanID, a.ApprovedAt)
		sameKey := a.PlanID == b.PlanID && a.ApprovedAt.Equal(b.ApprovedAt)
		if sameKey == (ab != ba) || (ab && ba) {
			t.Fatalf("a=%v/%s b=%v/%s: a>b %v, b>a %v", a.ApprovedAt, a.PlanID, b.ApprovedAt, b.PlanID, ab, ba)
		}
		again, err := NewSiteMap(a.SiteID, a.PlanID, a.ApprovedAt, nil)
		if err != nil || !again.ApprovedAt.Equal(a.ApprovedAt) || a.ApprovedAt.Location() != time.UTC || a.ApprovedAt.Nanosecond()%1000 != 0 {
			t.Fatalf("approvedAt %v not UTC microseconds or not idempotent (%v)", a.ApprovedAt, again.ApprovedAt)
		}
	})
}
