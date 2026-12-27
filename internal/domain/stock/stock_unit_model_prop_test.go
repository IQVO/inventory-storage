package stock

import (
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// unitModel is the oracle for one StockUnit: plain counters, the state enum and the
// custody facts, advanced by the rules the aggregate documents (ADR 0045, 0052). It never
// calls the aggregate's own helpers.
type unitModel struct {
	qty, reserved int
	state         State
	bin           shared.BinId
	site          shared.SiteID
	owner         shared.OwnerRef
	sealed        bool
	lotDate       LotDate
}

// gone reports a state whose quantity can never be used: unlocated, removed or held.
func (m *unitModel) gone() bool {
	return m.state == StateUnlocated || m.state == StateRemoved || m.state == StateHeld
}

func (m *unitModel) usable() int {
	if m.gone() {
		return 0
	}
	return m.qty - m.reserved
}

// goneErr is the error a refused mutation of an unusable unit carries.
func (m *unitModel) goneErr() error {
	if m.state == StateHeld {
		return ErrUnitHeld
	}
	return ErrUnitUnlocated
}

func (m *unitModel) reserveErr(q int) error {
	switch {
	case m.gone():
		return m.goneErr()
	case q > m.usable():
		return ErrInsufficientUsable
	}
	return nil
}

func (m *unitModel) applyReserve(q int) {
	m.reserved += q
	m.state = StateReserved
}

type unitHarness struct {
	u     *StockUnit
	m     unitModel
	other shared.OwnerRef
}

var (
	unitBins  = []shared.BinId{"A-1-1", "A-1-2", "B-2-1"}
	unitSites = []shared.SiteID{"", "DC1", "DC2"}
)

// positive draws a command quantity of at least 1: the use cases refuse 0 before the
// aggregate sees it (Observation O1 in PBT.md). anyQty also draws 0, for the commands
// that document ErrZeroQuantity.
// edge is the boundary the command is judged against (usable, reserved); both generators
// draw it, and one past it, often, so emptying a unit and over-asking by one are common.
func positive(t *rapid.T, label string, edge int) int {
	return rapid.OneOf(rapid.IntRange(1, 30), rapid.SampledFrom([]int{max(1, edge), edge + 1})).Draw(t, label)
}

func anyQty(t *rapid.T, label string, edge int) int {
	return rapid.OneOf(rapid.IntRange(0, 30), rapid.SampledFrom([]int{edge, edge + 1})).Draw(t, label)
}

// expect checks one command's error against the model's prediction: a refused command
// must carry the documented error, a predicted success must succeed and is then applied
// to the model. Either way the aggregate must equal the model afterwards, so a refused
// command that changed anything fails here.
func (h *unitHarness) expect(t *rapid.T, name string, got, want error, apply func()) {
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
	h.compare(t, name)
}

func (h *unitHarness) reserve(t *rapid.T) {
	q := positive(t, "q", h.m.usable())
	h.expect(t, "reserve", h.u.Reserve(shared.Quantity(q)), h.m.reserveErr(q), func() { h.m.applyReserve(q) })
}

func (h *unitHarness) drawOwner(t *rapid.T) shared.OwnerRef {
	return rapid.SampledFrom([]shared.OwnerRef{h.m.owner, h.other}).Draw(t, "owner")
}

func (h *unitHarness) reserveFor(t *rapid.T) {
	owner, q := h.drawOwner(t), positive(t, "q", h.m.usable())
	want := h.m.reserveErr(q)
	if owner != h.m.owner {
		want = shared.ErrOwnerMismatch
	}
	h.expect(t, "reserveFor", h.u.ReserveFor(owner, shared.Quantity(q)), want, func() { h.m.applyReserve(q) })
}

func (h *unitHarness) wholeErr(owner shared.OwnerRef) error {
	switch {
	case !h.m.sealed:
		return ErrNotSealedCase
	case h.m.qty == 0 || h.m.usable() != h.m.qty:
		return ErrInsufficientUsable
	case owner != h.m.owner:
		return shared.ErrOwnerMismatch
	}
	return nil
}

func (h *unitHarness) reserveWhole(t *rapid.T) {
	owner := h.drawOwner(t)
	want := h.wholeErr(owner)
	if can := h.u.CanReserveWhole(owner); can != (want == nil) {
		t.Fatalf("CanReserveWhole(%q) = %v, model predicts error %v", owner, can, want)
	}
	all := h.m.qty
	h.expect(t, "reserveWhole", h.u.ReserveWhole(owner), want, func() { h.m.applyReserve(all) })
}

func (h *unitHarness) release(t *rapid.T) {
	q := positive(t, "q", h.m.reserved)
	var want error
	if q > h.m.reserved {
		want = ErrInsufficientReserved
	}
	h.expect(t, "release", h.u.ReleaseReservation(shared.Quantity(q)), want, func() {
		h.m.reserved -= q
		if h.m.reserved == 0 && h.m.state == StateReserved {
			h.m.state = StateAvailable
		}
	})
}

// pick: a pick takes reserved eaches off the shelf. It does not look at the state, so a
// reserved quantity on an UNLOCATED unit is still pickable (Observation O2 in PBT.md).
func (h *unitHarness) pick(t *rapid.T) {
	q := positive(t, "q", h.m.reserved)
	var want error
	if q > h.m.reserved {
		want = ErrInsufficientReserved
	}
	h.expect(t, "pick", h.u.Pick(shared.Quantity(q)), want, func() {
		h.m.reserved -= q
		h.m.qty -= q
		h.m.state = StatePicked
		if h.m.qty == 0 {
			h.m.state = StateRemoved
		}
	})
}

func (h *unitHarness) relocateOut(t *rapid.T) {
	q := anyQty(t, "q", h.m.usable())
	want := h.m.reserveErr(q)
	if q == 0 {
		want = shared.ErrZeroQuantity
	}
	h.expect(t, "relocateOut", h.u.RelocateOut(shared.Quantity(q)), want, func() {
		h.m.qty -= q
		if h.m.qty == 0 {
			h.m.state = StateRemoved
		}
	})
}

func (h *unitHarness) add(t *rapid.T) {
	q := anyQty(t, "q", 0)
	var want error
	switch {
	case q == 0:
		want = shared.ErrZeroQuantity
	case h.m.gone():
		want = h.m.goneErr()
	}
	h.expect(t, "add", h.u.AddQuantity(shared.Quantity(q)), want, func() { h.m.qty += q })
}

func (h *unitHarness) moveTo(t *rapid.T) {
	bin := rapid.SampledFrom(unitBins).Draw(t, "bin")
	site := rapid.SampledFrom(unitSites).Draw(t, "site")
	var want error
	switch {
	case h.m.reserved > 0:
		want = ErrInsufficientUsable
	case h.m.gone():
		want = h.m.goneErr()
	}
	h.expect(t, "moveTo", h.u.MoveTo(bin, site), want, func() { h.m.bin, h.m.site = bin, site })
}

func (h *unitHarness) unlocate(t *rapid.T) {
	h.u.MarkUnlocated()
	h.m.state = StateUnlocated
	h.compare(t, "unlocate")
}

// observe reads the derived queries and checks them against the model.
func (h *unitHarness) observe(t *rapid.T) {
	site := rapid.SampledFrom(unitSites).Draw(t, "site")
	if got, want := h.u.IsAtSite(site), site != "" && site == h.m.site; got != want {
		t.Fatalf("IsAtSite(%q) = %v, want %v (model site %q)", site, got, want, h.m.site)
	}
	owner := h.drawOwner(t)
	if got, want := h.u.ReservableBy(owner), owner == h.m.owner && !h.m.sealed; got != want {
		t.Fatalf("ReservableBy(%q) = %v, want %v", owner, got, want)
	}
}

func (h *unitHarness) compare(t *rapid.T, after string) {
	u, m := h.u, h.m
	if u.Quantity().Int() != m.qty || u.Reserved().Int() != m.reserved || u.State() != m.state {
		t.Fatalf("after %s: unit qty=%d reserved=%d state=%s, model %+v", after, u.Quantity(), u.Reserved(), u.State(), m)
	}
	if u.BinID() != m.bin || u.SiteID() != m.site || u.OwnerRef() != m.owner || u.LotDate() != m.lotDate {
		t.Fatalf("after %s: unit bin=%s site=%s owner=%s lotDate=%+v, model %+v", after, u.BinID(), u.SiteID(), u.OwnerRef(), u.LotDate(), m)
	}
	if u.Usable().Int() != m.usable() || u.IsLoose() == m.sealed {
		t.Fatalf("after %s: usable=%d loose=%v, model usable=%d sealed=%v", after, u.Usable(), u.IsLoose(), m.usable(), m.sealed)
	}
}

// check is the invariant: quantities in range, REMOVED holds nothing, the state is legal,
// the version is the creation version, and the row the repository writes (every getter)
// rehydrates to the same unit.
func (h *unitHarness) check(t *rapid.T) {
	h.compare(t, "check")
	u := h.u
	if u.Reserved() < 0 || u.Reserved() > u.Quantity() {
		t.Fatalf("reserved %d outside 0..%d", u.Reserved(), u.Quantity())
	}
	if u.State() == StateRemoved && u.Quantity() != 0 {
		t.Fatalf("REMOVED unit holds %d", u.Quantity())
	}
	switch u.State() {
	case StateAvailable, StateReserved, StatePicked, StateRemoved, StateUnlocated, StateHeld:
	default:
		t.Fatalf("illegal state %q", u.State())
	}
	if u.Version() != 1 {
		t.Fatalf("version %d, want 1 (only the repository bumps it)", u.Version())
	}
	back := RehydrateStockUnitAtSite(u.ID(), u.SKU(), u.BinID(), u.Quantity(), u.Reserved(), u.State(), u.SiteID(), u.Version()).
		WithOwnership(u.OwnerRef(), u.PackState()).WithContainer(u.ContainerLPN()).WithLotDate(u.LotDate())
	if unitView(back) != unitView(u) {
		t.Fatalf("rehydrate round trip: %+v != %+v", unitView(back), unitView(u))
	}
}

// stockUnitView is everything a StockUnit exposes, i.e. what a repository persists.
type stockUnitView struct {
	id, lpn         string
	sku             shared.SKU
	bin             shared.BinId
	qty, reserved   shared.Quantity
	state           State
	site            shared.SiteID
	owner           shared.OwnerRef
	pack            PackState
	lotDate         LotDate
	version, usable int
}

func unitView(u *StockUnit) stockUnitView {
	return stockUnitView{
		id: u.ID(), lpn: u.ContainerLPN(), sku: u.SKU(), bin: u.BinID(), qty: u.Quantity(), reserved: u.Reserved(),
		state: u.State(), site: u.SiteID(), owner: u.OwnerRef(), pack: u.PackState(), version: u.Version(), usable: u.Usable().Int(),
		lotDate: u.LotDate(),
	}
}

func (h *unitHarness) actions() map[string]func(*rapid.T) {
	return map[string]func(*rapid.T){
		"reserve": h.reserve, "reserveFor": h.reserveFor, "reserveWhole": h.reserveWhole,
		"release": h.release, "pick": h.pick, "relocateOut": h.relocateOut, "splitOff": h.splitOff, "add": h.add,
		"moveTo": h.moveTo, "unlocate": h.unlocate, "observe": h.observe,
	}
}

// newUnitHarness starts from one of the three ways a unit comes to exist: stowed loose
// eaches, a stowed sealed case, or a rehydrated HELD row (ADR 0052).
func newUnitHarness(t *rapid.T) *unitHarness {
	qty := rapid.IntRange(1, 25).Draw(t, "initial")
	owner := rapid.SampledFrom([]shared.OwnerRef{"", "seller-1"}).Draw(t, "unitOwner")
	other := shared.OwnerRef("seller-2")
	if owner == "seller-1" {
		other = ""
	}
	m := unitModel{qty: qty, state: StateAvailable, bin: "A-1-1", site: "DC1", owner: owner}
	var (
		u   *StockUnit
		err error
	)
	switch rapid.SampledFrom([]string{"loose", "sealed", "held"}).Draw(t, "start") {
	case "loose":
		u, err = NewLooseUnit("su-1", "SKU-1", m.bin, shared.Quantity(qty), m.site, owner)
	case "sealed":
		u, err = NewSealedCaseUnit("su-1", "SKU-1", m.bin, shared.Quantity(qty), m.site, owner)
		m.sealed = true
	default:
		u = RehydrateStockUnitAtSite("su-1", "SKU-1", m.bin, shared.Quantity(qty), 0, StateHeld, m.site, 1).WithOwnership(owner, PackLoose)
		m.state = StateHeld
	}
	if err != nil {
		t.Fatalf("new unit: %v", err)
	}
	m.lotDate = LotDate{
		lot:       rapid.SampledFrom([]string{"", "L-1"}).Draw(t, "lot"),
		expiresOn: rapid.SampledFrom([]string{"", "2027-03-15"}).Draw(t, "expiresOn"),
	}
	return &unitHarness{u: u.WithLotDate(m.lotDate), m: m, other: other}
}

func runStockUnitModel(t *rapid.T, cov *modelCoverage) {
	h := newUnitHarness(t)
	cov.repeat(t, h.actions(), h.check, func() string { return string(h.m.state) })
}

// TestStockUnitModelProp drives one StockUnit through random Reserve / ReserveFor /
// ReserveWhole / ReleaseReservation / Pick / RelocateOut / AddQuantity / MoveTo /
// MarkUnlocated calls, legal and illegal, and compares every result, error and getter
// with the model.
func TestStockUnitModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runStockUnitModel(t, nil) })
}

// TestStockUnitModelPropCoverage asserts the generator exercises every command and
// reaches every non-initial state.
func TestStockUnitModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runStockUnitModel(t, cov) })
	cov.require(t, string(StateReserved), string(StatePicked), string(StateRemoved), string(StateUnlocated), string(StateHeld))
}

// splitOff is the exact-shortfall split (ADR 0062): usable eaches leave first,
// then reserved ones, which the lost unit carries.
func (h *unitHarness) splitOff(t *rapid.T) {
	q := anyQty(t, "q", h.m.usable())
	var want error
	switch {
	case q == 0:
		want = shared.ErrZeroQuantity
	case h.m.gone():
		want = h.m.goneErr()
	case h.m.sealed || q >= h.m.qty:
		want = ErrUnitNotSplittable
	}
	moved := max(0, q-h.m.usable())
	lost, gotMoved, err := h.u.SplitOffUnlocated("lost", shared.Quantity(q))
	if want == nil && err == nil && (gotMoved.Int() != moved || lost.Quantity().Int() != q || lost.Reserved().Int() != moved) {
		t.Fatalf("splitOff(%d): moved=%d lost qty=%d reserved=%d, model moved %d", q, gotMoved, lost.Quantity(), lost.Reserved(), moved)
	}
	if want == nil && err == nil && lost.LotDate() != h.m.lotDate {
		t.Fatalf("splitOff(%d): lost unit lot date %+v, model %+v", q, lost.LotDate(), h.m.lotDate)
	}
	h.expect(t, "splitOff", err, want, func() {
		h.m.qty -= q
		h.m.reserved -= moved
		if h.m.reserved == 0 && h.m.state == StateReserved {
			h.m.state = StateAvailable
		}
	})
}
