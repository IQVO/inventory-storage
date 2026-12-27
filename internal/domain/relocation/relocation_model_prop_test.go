package relocation

import (
	"errors"
	"fmt"
	"sort"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// relUnit is the model of one stock unit in the relocation world.
type relUnit struct {
	bin           shared.BinId
	qty, reserved int
	drawable      bool // the relocation's SKU, loose, fleet-owned, in no container
}

func (u relUnit) usable() int {
	if u.qty == 0 {
		return 0
	}
	return u.qty - u.reserved
}

// relocationHarness models two bins of one site and the stock units in them (ADR 0039):
// a relocation moves exactly its quantity of usable, loose, fleet-owned stock of its SKU
// from one bin to the other, drawing units in id order, or changes nothing at all.
type relocationHarness struct {
	units   []*stock.StockUnit
	bins    map[shared.BinId]*location.Bin
	mUnits  map[string]relUnit
	mOcc    map[shared.BinId]int
	mCap    map[shared.BinId]int
	applied []*Relocation
	seq     int
	outcome string
}

func (h *relocationHarness) other(bin shared.BinId) shared.BinId {
	if bin == fromCode {
		return toCode
	}
	return fromCode
}

// plan is the model's draw: eligible units in id order, each giving its usable quantity
// until the asked quantity is covered.
func (h *relocationHarness) plan(from shared.BinId, qty int) ([]Leg, bool) {
	ids := make([]string, 0, len(h.mUnits))
	for id, u := range h.mUnits {
		if u.bin == from && u.drawable && u.usable() > 0 {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	var legs []Leg
	for _, id := range ids {
		if qty == 0 {
			break
		}
		take := min(h.mUnits[id].usable(), qty)
		legs = append(legs, Leg{StockUnitID: id, Quantity: shared.Quantity(take)})
		qty -= take
	}
	return legs, qty == 0
}

// drawableUsable is what a relocation out of bin could take at most: the boundary value
// that, with a bin whose recorded occupancy lags its units, reaches the source-short path.
func (h *relocationHarness) drawableUsable(bin shared.BinId) int {
	n := 0
	for _, u := range h.mUnits {
		if u.bin == bin && u.drawable {
			n += u.usable()
		}
	}
	return n
}

func (h *relocationHarness) predict(from, to shared.BinId, qty int) ([]Leg, error) {
	legs, enough := h.plan(from, qty)
	switch {
	case !enough:
		return nil, stock.ErrInsufficientUsable
	case h.mOcc[to]+qty > h.mCap[to]:
		return nil, location.ErrBinFull
	case h.mOcc[from] < qty:
		return nil, location.ErrReleaseExceedsOccupancy
	}
	return legs, nil
}

func (h *relocationHarness) newRelocation(t *rapid.T, from shared.BinId, qty int) *Relocation {
	h.seq++
	r, err := New(Spec{ID: fmt.Sprintf("rel-%d", h.seq), SiteID: "WH1", SKU: "SKU-1", FromBin: from, ToBin: h.other(from),
		Quantity: shared.Quantity(qty), Reason: ReasonConsolidation, SourceRef: "plan-1"})
	if err != nil {
		t.Fatalf("new relocation: %v", err)
	}
	return r
}

func (h *relocationHarness) relocate(t *rapid.T) {
	from := rapid.SampledFrom([]shared.BinId{fromCode, toCode}).Draw(t, "from")
	qty := rapid.OneOf(rapid.IntRange(1, 25), rapid.Just(max(1, h.drawableUsable(from)))).Draw(t, "qty")
	r := h.newRelocation(t, from, qty)
	want, wantErr := h.predict(from, h.other(from), qty)
	destID := fmt.Sprintf("dest-%d", h.seq)
	out, err := r.Apply(h.units, h.bins[from], h.bins[h.other(from)], destID, at)
	if wantErr != nil {
		if !errors.Is(err, wantErr) {
			t.Fatalf("relocate %d from %s: got %v, want %v", qty, from, err, wantErr)
		}
		h.outcome = wantErr.Error()
		h.check(t)
		return
	}
	if err != nil {
		t.Fatalf("relocate %d from %s: unexpected %v", qty, from, err)
	}
	h.applyModel(t, r, out, want, destID)
}

// applyModel checks a successful relocation, then advances the model.
func (h *relocationHarness) applyModel(t *rapid.T, r *Relocation, out Outcome, want []Leg, destID string) {
	checkApplied(t, r, out, want, destID)
	for _, leg := range want {
		u := h.mUnits[leg.StockUnitID]
		u.qty -= leg.Quantity.Int()
		h.mUnits[leg.StockUnitID] = u
	}
	h.mOcc[r.FromBin()] -= r.Quantity().Int()
	h.mOcc[r.ToBin()] += r.Quantity().Int()
	h.mUnits[destID] = relUnit{bin: r.ToBin(), qty: r.Quantity().Int(), drawable: true}
	h.units = append(h.units, out.Destination)
	h.applied = append(h.applied, r)
	h.outcome = "APPLIED"
	h.check(t)
}

// checkApplied is the postcondition of a successful Apply: the model's legs, one touched
// unit per leg, a fresh AVAILABLE destination unit holding the whole quantity in the
// destination bin, and a StockRelocated event naming the move.
func checkApplied(t *rapid.T, r *Relocation, out Outcome, want []Leg, destID string) {
	if got := r.Legs(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("legs %v, model %v", got, want)
	}
	if len(out.Touched) != len(want) {
		t.Fatalf("touched %d units, model drew %d", len(out.Touched), len(want))
	}
	d := out.Destination
	if d.ID() != destID || d.BinID() != r.ToBin() || d.Quantity() != r.Quantity() || d.SiteID() != "WH1" || d.State() != stock.StateAvailable || r.DestinationStockUnitID() != destID {
		t.Fatalf("destination %+v", d)
	}
	ev := r.Event()
	if ev.RelocationID != r.ID() || ev.FromBin != r.FromBin() || ev.ToBin != r.ToBin() || ev.Quantity != r.Quantity() || !ev.OccurredAt().Equal(at) || ev.EventName() != "StockRelocated" {
		t.Fatalf("event %+v", ev)
	}
}

// reapply: an applied relocation never applies again, whatever it is given.
func (h *relocationHarness) reapply(t *rapid.T) {
	if len(h.applied) == 0 {
		t.Skip("nothing applied yet")
	}
	r := rapid.SampledFrom(h.applied).Draw(t, "applied")
	_, err := r.Apply(h.units, h.bins[r.FromBin()], h.bins[r.ToBin()], "dest-again", at)
	if !errors.Is(err, ErrAlreadyApplied) {
		t.Fatalf("reapply %s: %v, want ErrAlreadyApplied", r.ID(), err)
	}
	h.check(t)
}

// misapply hands a fresh relocation the wrong bins, an empty destination id or a site
// its bins are not in: refused with the documented error, nothing moves.
func (h *relocationHarness) misapply(t *rapid.T) {
	from := rapid.SampledFrom([]shared.BinId{fromCode, toCode}).Draw(t, "from")
	r := h.newRelocation(t, from, 1)
	fromBin, toBin, dest := h.bins[from], h.bins[h.other(from)], "dest-x"
	want := ErrBinMismatch
	switch rapid.SampledFrom([]string{"swapped", "emptyDest", "otherSite"}).Draw(t, "how") {
	case "swapped":
		fromBin, toBin = toBin, fromBin
	case "emptyDest":
		dest, want = " ", ErrEmptyID
	default:
		r.spec.SiteID, want = "WH2", ErrBinNotAtSite
	}
	if _, err := r.Apply(h.units, fromBin, toBin, dest, at); !errors.Is(err, want) {
		t.Fatalf("misapply: %v, want %v", err, want)
	}
	h.check(t)
}

// reserve changes what is usable, through the unit's own command.
func (h *relocationHarness) reserve(t *rapid.T) {
	i := rapid.IntRange(0, len(h.units)-1).Draw(t, "unit")
	u := h.units[i]
	m := h.mUnits[u.ID()]
	q := rapid.IntRange(1, 5).Draw(t, "q")
	if u.Reserve(shared.Quantity(q)) == nil {
		m.reserved += q
		h.mUnits[u.ID()] = m
	}
	h.check(t)
}

func (h *relocationHarness) check(t *rapid.T) {
	for _, u := range h.units {
		m := h.mUnits[u.ID()]
		if u.Quantity().Int() != m.qty || u.Reserved().Int() != m.reserved || u.BinID() != m.bin {
			t.Fatalf("unit %s qty=%d reserved=%d bin=%s, model %+v", u.ID(), u.Quantity(), u.Reserved(), u.BinID(), m)
		}
		if m.qty == 0 && u.State() != stock.StateRemoved {
			t.Fatalf("emptied unit %s is %s, want REMOVED", u.ID(), u.State())
		}
	}
	for id, b := range h.bins {
		if b.Occupied().Int() != h.mOcc[id] || b.Occupied().Int() > b.Capacity().Int() {
			t.Fatalf("bin %s occupied %d / %d, model %d", id, b.Occupied(), b.Capacity(), h.mOcc[id])
		}
	}
	for _, r := range h.applied {
		back := Rehydrate(r.spec, r.Legs(), r.DestinationStockUnitID(), r.OccurredAt())
		if fmt.Sprint(back.Legs()) != fmt.Sprint(r.Legs()) || back.Event() != r.Event() || back.DestinationStockUnitID() != r.DestinationStockUnitID() {
			t.Fatalf("rehydrate round trip of %s differs", r.ID())
		}
	}
}

func (h *relocationHarness) addUnit(t *rapid.T, id string, bin shared.BinId) {
	qty := rapid.IntRange(1, 10).Draw(t, "unitQty")
	kind := rapid.SampledFrom([]string{"loose", "loose", "sealed", "owned", "otherSKU", "inTote"}).Draw(t, "unitKind")
	sku, owner := shared.SKU("SKU-1"), shared.OwnerRef("")
	switch kind {
	case "owned":
		owner = "seller-1"
	case "otherSKU":
		sku = "SKU-2"
	}
	var u *stock.StockUnit
	var err error
	if kind == "sealed" {
		u, err = stock.NewSealedCaseUnit(id, sku, bin, shared.Quantity(qty), "WH1", owner)
	} else {
		u, err = stock.NewLooseUnit(id, sku, bin, shared.Quantity(qty), "WH1", owner)
	}
	if err != nil {
		t.Fatalf("unit: %v", err)
	}
	if kind == "inTote" {
		u.WithContainer("TOTE-1")
	}
	h.units = append(h.units, u)
	h.mUnits[id] = relUnit{bin: bin, qty: qty, drawable: kind == "loose"}
	h.mOcc[bin] += qty
}

func newRelocationHarness(t *rapid.T) *relocationHarness {
	h := &relocationHarness{bins: map[shared.BinId]*location.Bin{}, mUnits: map[string]relUnit{}, mOcc: map[shared.BinId]int{}, mCap: map[shared.BinId]int{}}
	n := rapid.IntRange(1, 6).Draw(t, "units")
	for i := range n {
		h.addUnit(t, fmt.Sprintf("u%d", i), rapid.SampledFrom([]shared.BinId{fromCode, toCode}).Draw(t, "unitBin"))
	}
	for _, id := range []shared.BinId{fromCode, toCode} {
		h.mOcc[id] = max(0, h.mOcc[id]+rapid.IntRange(-4, 1).Draw(t, "occSlack"))
		h.mCap[id] = h.mOcc[id] + rapid.IntRange(0, 15).Draw(t, "free")
		h.bins[id] = location.RehydrateBinAtSite(id, shared.Quantity(h.mCap[id]), shared.Quantity(h.mOcc[id]), "WH1", 1)
	}
	return h
}

func runRelocationModel(t *rapid.T, cov *modelCoverage) {
	h := newRelocationHarness(t)
	h.outcome = "START"
	cov.repeat(t, map[string]func(*rapid.T){"relocate": h.relocate, "reapply": h.reapply, "misapply": h.misapply, "reserve": h.reserve},
		h.check, func() string { return h.outcome })
}

// TestRelocationModelProp moves stock back and forth between two bins with random
// quantities, reservations, re-applies and mis-applies, and checks every unit, bin, leg
// and event against the model: conservation, id-order draw, all-or-nothing.
func TestRelocationModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runRelocationModel(t, nil) })
}

func TestRelocationModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runRelocationModel(t, cov) })
	cov.require(t, "APPLIED", stock.ErrInsufficientUsable.Error(), location.ErrBinFull.Error(), location.ErrReleaseExceedsOccupancy.Error())
}
