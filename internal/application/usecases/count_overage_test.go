package usecases_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/product"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// Count-overage reconciliation (ADR 0057): RunCycleCount records the surplus,
// ReconcileCountOverage settles it, against the in-memory adapters.

const ovBin = shared.BinId("WH1-STOR-AMB-A01-01-01-A")

type overageWorld struct {
	levelEnv
	Overages  *memory.CountOverageRepo
	count     *usecases.RunCycleCount
	reconcile *usecases.ReconcileCountOverage
	list      *usecases.ListCountOverages
}

func newOverageWorld(t *testing.T) *overageWorld {
	t.Helper()
	e := newLevelEnv(t)
	w := &overageWorld{levelEnv: e, Overages: memory.NewCountOverageRepo()}
	w.count = &usecases.RunCycleCount{Stock: e.Stock, Events: e.Events, Clock: e.Clock, Levels: e.Levels, Overages: w.Overages}
	w.reconcile = &usecases.ReconcileCountOverage{
		Overages: w.Overages, Stock: e.Stock, Locations: e.Locations, Events: e.Events, Clock: e.Clock, Levels: e.Levels,
		Placement: &usecases.StowStock{Stock: e.Stock, Locations: e.Locations, Classifications: e.Classifications},
	}
	w.list = &usecases.ListCountOverages{Overages: w.Overages}
	return w
}

// stowLoose seeds a located unit of sku for owner in ovBin through the repos.
func (w *overageWorld) stowLoose(t *testing.T, sku string, qty int, owner shared.OwnerRef) {
	t.Helper()
	id, _ := w.Stock.NextID(context.Background())
	u, err := stock.NewLooseUnit(id, mustSKU(t, sku), ovBin, mustQty(t, qty), "WH1", owner)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Stock.Save(context.Background(), u); err != nil {
		t.Fatal(err)
	}
	bin, _ := w.Locations.FindByID(context.Background(), ovBin)
	if err := bin.Occupy(mustQty(t, qty)); err != nil {
		t.Fatal(err)
	}
	if err := w.Locations.Save(context.Background(), bin); err != nil {
		t.Fatal(err)
	}
}

func (w *overageWorld) countWith(t *testing.T, counted int, lines ...usecases.CountLine) usecases.CycleCountResult {
	t.Helper()
	res, err := w.count.ExecuteWithLines(context.Background(), ovBin, mustQty(t, counted), lines)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	return res
}

func (w *overageWorld) usable(t *testing.T, sku string) int {
	t.Helper()
	u, err := (&usecases.GetUsable{Stock: w.Stock}).Execute(context.Background(), mustSKU(t, sku))
	if err != nil {
		t.Fatal(err)
	}
	return u.Usable.Int()
}

func (w *overageWorld) occupied(t *testing.T) int {
	t.Helper()
	bin, _ := w.Locations.FindByID(context.Background(), ovBin)
	return bin.Occupied().Int()
}

func (w *overageWorld) unitCount(t *testing.T) int {
	t.Helper()
	units, err := w.Stock.FindByBin(context.Background(), ovBin)
	if err != nil {
		t.Fatal(err)
	}
	return len(units)
}

func (w *overageWorld) named(name string) int {
	n := 0
	for _, ev := range w.Events.Events() {
		if ev.EventName() == name {
			n++
		}
	}
	return n
}

func line(sku string, owner shared.OwnerRef, counted int) usecases.CountLine {
	return usecases.CountLine{SKU: shared.SKU(sku), OwnerRef: owner, Counted: shared.Quantity(counted)}
}

func (w *overageWorld) onlyOverage(t *testing.T) *stock.CountOverage {
	t.Helper()
	all, err := w.list.Execute(context.Background(), stock.OverageQuery{})
	if err != nil || len(all) != 1 {
		t.Fatalf("overages = %d %v, want exactly 1", len(all), err)
	}
	return all[0]
}

// --- RunCycleCount records the overage --------------------------------------

func TestRunCycleCount_OverageWithoutBreakdown_RecordsOneOpenOverageNamingNoSKU(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")

	res := w.countWith(t, 15)

	if !res.Discrepancy || len(res.Overages) != 1 || res.CountID == "" {
		t.Fatalf("result = %+v, want a discrepancy with one overage and a count id", res)
	}
	o := w.onlyOverage(t)
	if o.State() != stock.OverageOpen || o.Quantity().Int() != 5 || o.SKU() != "" || o.OwnerRef() != "" || o.BinID() != ovBin || o.CountID() != res.CountID ||
		res.Overages[0].ID() != o.ID() {
		t.Fatalf("overage = state %s qty %d sku %q owner %q bin %s count %s (result %s)", o.State(), o.Quantity().Int(), o.SKU(), o.OwnerRef(), o.BinID(), o.CountID(), res.Overages[0].ID())
	}
	w.requireRecordedNotBooked(t)
}

// requireRecordedNotBooked: recording is not booking. Usable stock and
// occupancy are untouched, and the count's own facts are published as before.
func (w *overageWorld) requireRecordedNotBooked(t *testing.T) {
	t.Helper()
	if w.usable(t, "SKU-1") != 10 || w.occupied(t) != 10 {
		t.Fatalf("an OPEN overage changed stock: usable %d occupied %d", w.usable(t, "SKU-1"), w.occupied(t))
	}
	if w.named("DiscrepancyDetected") != 1 || w.named("CycleCountCompleted") != 1 || w.named("ItemUnlocated") != 0 {
		t.Fatalf("events: discrepancy %d completed %d unlocated %d", w.named("DiscrepancyDetected"), w.named("CycleCountCompleted"), w.named("ItemUnlocated"))
	}
}

func TestRunCycleCount_OverageWithBreakdown_NamesTheSKUsThatCountedMore(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	w.stowLoose(t, "SKU-2", 4, "")

	// System 14, counted 20: SKU-1 +3, SKU-2 +0, SKU-3 (unknown to the bin) +3.
	res := w.countWith(t, 20, line("SKU-1", "", 13), line("SKU-2", "", 4), line("SKU-3", "", 3))

	if len(res.Overages) != 2 {
		t.Fatalf("overages = %d, want 2", len(res.Overages))
	}
	got := map[shared.SKU]int{}
	for _, o := range res.Overages {
		got[o.SKU()] += o.Quantity().Int()
		if o.CountID() != res.CountID {
			t.Fatalf("overage %s links count %s, want %s", o.ID(), o.CountID(), res.CountID)
		}
	}
	if got["SKU-1"] != 3 || got["SKU-3"] != 3 || len(got) != 2 {
		t.Fatalf("shares = %v, want SKU-1:3 SKU-3:3", got)
	}
}

func TestRunCycleCount_OverageBreakdown_SplitsByOwner(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 5, "seller-a")

	res := w.countWith(t, 9, line("SKU-1", "seller-a", 5), line("SKU-1", "seller-b", 4))

	if len(res.Overages) != 1 || res.Overages[0].OwnerRef() != "seller-b" || res.Overages[0].Quantity().Int() != 4 {
		t.Fatalf("overages = %+v, want one of 4 for seller-b", res.Overages)
	}
}

func TestRunCycleCount_OverageBreakdown_TrimsExcessesToTheBinWideSurplus(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	w.stowLoose(t, "SKU-2", 10, "")

	// System 20, counted 22: SKU-1 +5 and SKU-3 +4 exceed, SKU-2 is short 7.
	// The bin-wide surplus is 2, so the booked shares never add up to more.
	res := w.countWith(t, 22, line("SKU-1", "", 15), line("SKU-2", "", 3), line("SKU-3", "", 4))

	total := 0
	for _, o := range res.Overages {
		total += o.Quantity().Int()
	}
	if total != 2 || len(res.Overages) != 1 || res.Overages[0].SKU() != "SKU-1" {
		t.Fatalf("overages = %d totalling %d (first %s), want one SKU-1 share of 2", len(res.Overages), total, res.Overages[0].SKU())
	}
}

func TestRunCycleCount_BreakdownIsValidatedBeforeAnythingIsRead(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	cases := map[string]struct {
		counted int
		lines   []usecases.CountLine
		want    error
	}{
		"lines below counted": {15, []usecases.CountLine{line("SKU-1", "", 10)}, usecases.ErrCountLinesMismatch},
		"lines above counted": {12, []usecases.CountLine{line("SKU-1", "", 13)}, usecases.ErrCountLinesMismatch},
		"duplicate line":      {12, []usecases.CountLine{line("SKU-1", "", 6), line("SKU-1", "", 6)}, usecases.ErrDuplicateCountLine},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := w.count.ExecuteWithLines(context.Background(), ovBin, mustQty(t, tc.counted), tc.lines)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if len(w.Events.Events()) != 0 {
				t.Fatalf("a refused count published %d events", len(w.Events.Events()))
			}
		})
	}
	all, _ := w.list.Execute(context.Background(), stock.OverageQuery{})
	if len(all) != 0 {
		t.Fatalf("a refused count recorded %d overages", len(all))
	}
}

func TestRunCycleCount_SameSKUDifferentOwnersIsNotADuplicate(t *testing.T) {
	w := newOverageWorld(t)
	res := w.countWith(t, 3, line("SKU-1", "seller-a", 1), line("SKU-1", "seller-b", 2))
	if len(res.Overages) != 2 {
		t.Fatalf("overages = %d, want one per owner", len(res.Overages))
	}
}

func TestRunCycleCount_NoOverageRecordedWithoutASurplus(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	for _, counted := range []int{10, 4} { // exact match, then a shortfall
		res := w.countWith(t, counted)
		if len(res.Overages) != 0 || res.CountID != "" {
			t.Fatalf("count of %d recorded overages %v (count %q)", counted, res.Overages, res.CountID)
		}
	}
	if all, _ := w.list.Execute(context.Background(), stock.OverageQuery{}); len(all) != 0 {
		t.Fatalf("stored overages = %d, want none", len(all))
	}
}

func TestRunCycleCount_WithoutAnOverageRepo_ReportsTheDiscrepancyOnly(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	w.count.Overages = nil

	res := w.countWith(t, 15)
	if !res.Discrepancy || len(res.Overages) != 0 || res.CountID != "" {
		t.Fatalf("result = %+v", res)
	}
}

type failingOverageRepo struct {
	ports.CountOverageRepo
	failSave, failNextID, failNextCountID bool
}

func (f failingOverageRepo) Save(ctx context.Context, o *stock.CountOverage) error {
	if f.failSave {
		return errFake
	}
	return f.CountOverageRepo.Save(ctx, o)
}

func (f failingOverageRepo) NextID(ctx context.Context) (string, error) {
	if f.failNextID {
		return "", errFake
	}
	return f.CountOverageRepo.NextID(ctx)
}

func (f failingOverageRepo) NextCountID(ctx context.Context) (string, error) {
	if f.failNextCountID {
		return "", errFake
	}
	return f.CountOverageRepo.NextCountID(ctx)
}

func TestRunCycleCount_OverageRepoFailures_Propagate(t *testing.T) {
	for name, repo := range map[string]failingOverageRepo{
		"save":          {failSave: true},
		"next id":       {failNextID: true},
		"next count id": {failNextCountID: true},
	} {
		t.Run(name, func(t *testing.T) {
			w := newOverageWorld(t)
			w.stowLoose(t, "SKU-1", 10, "")
			repo.CountOverageRepo = w.Overages
			w.count.Overages = repo
			if _, err := w.count.Execute(context.Background(), ovBin, mustQty(t, 15)); !errors.Is(err, errFake) {
				t.Fatalf("err = %v, want errFake", err)
			}
		})
	}
}

// --- ReconcileCountOverage ---------------------------------------------------

func (w *overageWorld) decide(t *testing.T, id string, d stock.OverageDecision, sku, note string) (*stock.CountOverage, error) {
	t.Helper()
	return w.reconcile.Execute(context.Background(), usecases.ReconcileCountOverageCommand{
		OverageID: id, Decision: d, SKU: shared.SKU(sku), Note: note,
	})
}

func TestReconcile_Approve_BooksALooseUnitAndPublishes(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	res := w.countWith(t, 15, line("SKU-1", "", 10), line("SKU-9", "seller-a", 5))
	if len(res.Overages) != 1 {
		t.Fatalf("setup: overages = %d", len(res.Overages))
	}
	before := len(w.levelEvents())

	o, err := w.decide(t, res.Overages[0].ID(), stock.DecisionApprove, "", "found behind the rack")
	if err != nil {
		t.Fatalf("approve: %v", err)
	}

	if o.State() != stock.OverageApproved || o.StockUnitID() == "" || o.Note() != "found behind the rack" || o.DecidedAt().IsZero() {
		t.Fatalf("overage = %s unit %q note %q decided %v", o.State(), o.StockUnitID(), o.Note(), o.DecidedAt())
	}
	w.requireBookedUnit(t, o)
	w.requireCountLevelChange(t, o, before)
	w.requireReconciledEvent(t, o)
}

// requireCountLevelChange: the ledger move rides the same transaction as a
// COUNT level change.
func (w *overageWorld) requireCountLevelChange(t *testing.T, o *stock.CountOverage, before int) {
	t.Helper()
	levels := w.levelEvents()
	if len(levels) != before+1 {
		t.Fatalf("level events %d, want %d", len(levels), before+1)
	}
	last := levels[len(levels)-1]
	if last.Reason != shared.BinLevelCount || last.BinID != ovBin || last.SKU != o.SKU() || last.OnHand != o.Quantity() || last.OwnerRef != o.OwnerRef() {
		t.Fatalf("level event = %+v", last)
	}
}

func (w *overageWorld) requireReconciledEvent(t *testing.T, o *stock.CountOverage) {
	t.Helper()
	rec := w.lastReconciled()
	if rec.OverageID != o.ID() || rec.BinID != ovBin || rec.SKU != o.SKU() || rec.Quantity != o.Quantity() || rec.Decision != "APPROVE" || rec.StockUnitID != o.StockUnitID() {
		t.Fatalf("CountOverageReconciled = %+v", rec)
	}
	if !rec.OccurredAt().Equal(w.Clock.Now()) {
		t.Fatalf("occurred at %v, want the decision instant", rec.OccurredAt())
	}
}

// requireBookedUnit: the approval booked the overage as a usable loose unit.
func (w *overageWorld) requireBookedUnit(t *testing.T, o *stock.CountOverage) {
	t.Helper()
	unit, _ := w.Stock.FindByID(context.Background(), o.StockUnitID())
	if unit == nil || unit.SKU() != o.SKU() || unit.BinID() != ovBin || unit.Quantity() != o.Quantity() || unit.SiteID() != "WH1" ||
		unit.OwnerRef() != o.OwnerRef() || unit.State() != stock.StateAvailable || !unit.IsLoose() {
		t.Fatalf("booked unit = %+v", unit)
	}
	if unit.Usable() != o.Quantity() || w.occupied(t) != 10+o.Quantity().Int() {
		t.Fatalf("unit usable %d occupied %d after approving %d", unit.Usable().Int(), w.occupied(t), o.Quantity().Int())
	}
}

func (w *overageWorld) lastReconciled() shared.CountOverageReconciled {
	var rec shared.CountOverageReconciled
	for _, ev := range w.Events.Events() {
		if r, ok := ev.(shared.CountOverageReconciled); ok {
			rec = r
		}
	}
	return rec
}

func (w *overageWorld) lastRejected() shared.CountOverageRejected {
	var rej shared.CountOverageRejected
	for _, ev := range w.Events.Events() {
		if r, ok := ev.(shared.CountOverageRejected); ok {
			rej = r
		}
	}
	return rej
}

func TestReconcile_Approve_WithoutABreakdown_TheApprovalSuppliesTheSKU(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	res := w.countWith(t, 13)
	id := res.Overages[0].ID()

	if _, err := w.decide(t, id, stock.DecisionApprove, "", ""); !errors.Is(err, stock.ErrOverageSKURequired) {
		t.Fatalf("approve with no sku = %v, want ErrOverageSKURequired", err)
	}
	if w.onlyOverage(t).State() != stock.OverageOpen || w.occupied(t) != 10 || w.named("CountOverageReconciled") != 0 {
		t.Fatal("a refused approval changed state")
	}

	o, err := w.decide(t, id, stock.DecisionApprove, "SKU-7", "")
	if err != nil || o.SKU() != "SKU-7" {
		t.Fatalf("approve = %v %v", o, err)
	}
	if w.usable(t, "SKU-7") != 3 || w.usable(t, "SKU-1") != 10 {
		t.Fatalf("usable SKU-7 %d SKU-1 %d", w.usable(t, "SKU-7"), w.usable(t, "SKU-1"))
	}
	if stored := w.onlyOverage(t); stored.SKU() != "SKU-7" || stored.State() != stock.OverageApproved {
		t.Fatalf("stored overage = %s %s", stored.State(), stored.SKU())
	}
}

func TestReconcile_Approve_SKUDifferentFromTheCountedOneIsRefused(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	res := w.countWith(t, 13, line("SKU-1", "", 10), line("SKU-2", "", 3))
	if _, err := w.decide(t, res.Overages[0].ID(), stock.DecisionApprove, "SKU-3", ""); !errors.Is(err, stock.ErrOverageSKUMismatch) {
		t.Fatalf("err = %v, want ErrOverageSKUMismatch", err)
	}
	if w.occupied(t) != 10 {
		t.Fatalf("occupied = %d", w.occupied(t))
	}
}

func TestReconcile_Reject_BooksNothing(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	res := w.countWith(t, 15)
	levelsBefore := len(w.levelEvents())

	o, err := w.decide(t, res.Overages[0].ID(), stock.DecisionReject, "SKU-IGNORED", "recount found nothing")
	if err != nil {
		t.Fatalf("reject: %v", err)
	}
	if o.State() != stock.OverageRejected || o.StockUnitID() != "" || o.Note() != "recount found nothing" || o.SKU() != "" {
		t.Fatalf("overage = %s unit %q note %q sku %q", o.State(), o.StockUnitID(), o.Note(), o.SKU())
	}
	if w.usable(t, "SKU-1") != 10 || w.occupied(t) != 10 || len(w.levelEvents()) != levelsBefore ||
		w.named("CountOverageRejected") != 1 || w.named("CountOverageReconciled") != 0 {
		t.Fatalf("a rejection booked stock or published wrongly: usable %d occupied %d rejected %d reconciled %d",
			w.usable(t, "SKU-1"), w.occupied(t), w.named("CountOverageRejected"), w.named("CountOverageReconciled"))
	}
	w.requireRejectedEvent(t, o)
}

func (w *overageWorld) requireRejectedEvent(t *testing.T, o *stock.CountOverage) {
	t.Helper()
	rej := w.lastRejected()
	if rej.OverageID != o.ID() || rej.BinID != ovBin || rej.Quantity != o.Quantity() || rej.Decision != "REJECT" || !rej.OccurredAt().Equal(w.Clock.Now()) {
		t.Fatalf("CountOverageRejected = %+v", rej)
	}
}

func TestReconcile_ADecidedOverageIsClosed(t *testing.T) {
	for _, first := range []stock.OverageDecision{stock.DecisionApprove, stock.DecisionReject} {
		for _, second := range []stock.OverageDecision{stock.DecisionApprove, stock.DecisionReject} {
			t.Run(string(first)+" then "+string(second), func(t *testing.T) {
				w := newOverageWorld(t)
				w.stowLoose(t, "SKU-1", 10, "")
				id := w.countWith(t, 15, line("SKU-1", "", 15)).Overages[0].ID()
				if _, err := w.decide(t, id, first, "", ""); err != nil {
					t.Fatal(err)
				}
				occupied, events := w.occupied(t), len(w.Events.Events())

				if _, err := w.decide(t, id, second, "", "again"); !errors.Is(err, stock.ErrCountOverageClosed) {
					t.Fatalf("second decision = %v, want ErrCountOverageClosed", err)
				}
				if w.occupied(t) != occupied || len(w.Events.Events()) != events {
					t.Fatalf("a closed overage was booked again: occupied %d events %d", w.occupied(t), len(w.Events.Events()))
				}
				if w.onlyOverage(t).Note() == "again" {
					t.Fatal("the refused decision overwrote the first")
				}
			})
		}
	}
}

func TestReconcile_UnknownAndInvalid(t *testing.T) {
	w := newOverageWorld(t)
	if _, err := w.decide(t, "co-nope", stock.DecisionApprove, "SKU-1", ""); !errors.Is(err, usecases.ErrCountOverageNotFound) {
		t.Fatalf("unknown id = %v", err)
	}
	if _, err := w.decide(t, "co-nope", stock.DecisionReject, "", ""); !errors.Is(err, usecases.ErrCountOverageNotFound) {
		t.Fatalf("unknown id on reject = %v", err)
	}
	if _, err := w.decide(t, "co-1", "MAYBE", "", ""); !errors.Is(err, stock.ErrInvalidOverageDecision) {
		t.Fatalf("invalid decision = %v", err)
	}
}

func TestReconcile_NoteTooLong_RefusesBothDecisions(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	id := w.countWith(t, 15, line("SKU-1", "", 15)).Overages[0].ID()
	long := strings.Repeat("n", stock.MaxOverageNote+1)
	for _, d := range []stock.OverageDecision{stock.DecisionApprove, stock.DecisionReject} {
		if _, err := w.decide(t, id, d, "", long); !errors.Is(err, stock.ErrOverageNoteTooLong) {
			t.Fatalf("%s with a long note = %v", d, err)
		}
	}
	if w.onlyOverage(t).State() != stock.OverageOpen {
		t.Fatal("a refused note changed the overage")
	}
}

// An approval the bin cannot take leaves the overage OPEN and the bin as it was.
func TestReconcile_Approve_RefusalsLeaveEverythingUntouched(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, w *overageWorld)
		want  error
	}{
		{"bin is gone", func(t *testing.T, w *overageWorld) { w.reconcile.Locations = memory.NewLocationRepo() }, usecases.ErrBinNotFound},
		{"bin has no known site", func(t *testing.T, w *overageWorld) {
			// A bin id that is not a location code and has no recorded site.
			bin, _ := location.NewBin("LEGACY-1", mustQty(t, 100))
			_ = w.Locations.Save(context.Background(), bin)
			w.relocateOverage(t, "LEGACY-1")
		}, usecases.ErrBinSiteUnknown},
		{"bin is full", func(t *testing.T, w *overageWorld) {
			bin, _ := w.Locations.FindByID(context.Background(), ovBin)
			if err := bin.Resize(mustQty(t, 11)); err != nil {
				t.Fatal(err)
			}
			_ = w.Locations.Save(context.Background(), bin)
		}, location.ErrBinFull},
		{"hazard classes are incompatible", func(t *testing.T, w *overageWorld) {
			classifyAndSaveWithDOT(t, w.env, "SKU-OCC", []product.HandlingTag{product.Hazmat}, "", 8)
			classifyAndSaveWithDOT(t, w.env, "SKU-1", []product.HandlingTag{product.Hazmat}, "", 1)
			seedOccupant(t, w.env, "SKU-OCC", ovBin, 1)
		}, usecases.ErrHazmatClassIncompatible},
		{"hazmat sku into a non-hazmat bin", func(t *testing.T, w *overageWorld) {
			classifyAndSave(t, w.env, "SKU-1", []product.HandlingTag{product.Hazmat}, "")
			w.reconcile.Placement.LocationLookup = &fakeLocationLookup{attrs: map[shared.BinId]product.SlotAttributes{ovBin: {Known: true}}}
		}, usecases.ErrHazmatZoneRequired},
		{"classification lookup is down", func(t *testing.T, w *overageWorld) {
			classifyAndSave(t, w.env, "SKU-1", []product.HandlingTag{product.Hazmat}, "")
			w.reconcile.Placement.LocationLookup = &fakeLocationLookup{failErr: errFake}
		}, usecases.ErrLocationClassificationUnavailable},
		{"bin holds containers only", func(t *testing.T, w *overageWorld) {
			w.reconcile.Placement.LocationTypes = fixedLocationType(location.TypeAutomatedStorage)
		}, usecases.ErrAutomatedStorageRequiresContainer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newOverageWorld(t)
			w.stowLoose(t, "SKU-1", 10, "")
			id := w.countWith(t, 15, line("SKU-1", "", 15)).Overages[0].ID()
			tc.setup(t, w)
			units := w.unitCount(t)
			events := len(w.Events.Events())

			if _, err := w.decide(t, id, stock.DecisionApprove, "", ""); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if w.onlyOverage(t).State() != stock.OverageOpen || w.unitCount(t) != units || len(w.Events.Events()) != events {
				t.Fatalf("a refused approval changed state: units %d events %d", w.unitCount(t), len(w.Events.Events()))
			}
			// The same overage stays decidable: a rejection still works.
			if _, err := w.decide(t, id, stock.DecisionReject, "", ""); err != nil {
				t.Fatalf("reject after a refused approval: %v", err)
			}
		})
	}
}

// relocateOverage points the only overage at another bin (a stored row edit).
func (w *overageWorld) relocateOverage(t *testing.T, bin shared.BinId) {
	t.Helper()
	o := w.onlyOverage(t)
	moved, err := stock.NewCountOverage(o.ID(), stock.OverageSource{CountID: o.CountID(), BinID: bin, SKU: "SKU-1", Quantity: o.Quantity()}, o.DetectedAt())
	if err != nil {
		t.Fatal(err)
	}
	repo := memory.NewCountOverageRepo()
	_ = repo.Save(context.Background(), moved)
	w.reconcile.Overages = repo
}

type fixedLocationType string

func (f fixedLocationType) LocationType(context.Context, shared.BinId) (string, error) {
	return string(f), nil
}

// A failure after the writes (the event publish) fails the whole decision, and
// the unit of work is told so it can roll the writes back.
type countingUnitOfWork struct{ ran, failed int }

func (u *countingUnitOfWork) Execute(ctx context.Context, fn func(context.Context) error) error {
	u.ran++
	err := fn(ctx)
	if err != nil {
		u.failed++
	}
	return err
}

type failingOn struct {
	ports.EventPublisher
	name string
}

func (f failingOn) Publish(ctx context.Context, ev shared.DomainEvent) error {
	if ev.EventName() == f.name {
		return errFake
	}
	return f.EventPublisher.Publish(ctx, ev)
}

func TestReconcile_RunsInOneUnitOfWork_AFailureSurfacesToIt(t *testing.T) {
	for _, tc := range []struct {
		name string
		d    stock.OverageDecision
		fail string
	}{
		{"approve", stock.DecisionApprove, "CountOverageReconciled"},
		{"reject", stock.DecisionReject, "CountOverageRejected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newOverageWorld(t)
			w.stowLoose(t, "SKU-1", 10, "")
			id := w.countWith(t, 15, line("SKU-1", "", 15)).Overages[0].ID()
			uow := &countingUnitOfWork{}
			w.reconcile.UnitOfWork = uow
			w.reconcile.Events = failingOn{EventPublisher: w.Events, name: tc.fail}

			if _, err := w.decide(t, id, tc.d, "", ""); !errors.Is(err, errFake) {
				t.Fatalf("err = %v, want errFake", err)
			}
			if uow.ran != 1 || uow.failed != 1 {
				t.Fatalf("unit of work ran %d failed %d, want 1 and 1: every write must sit inside it", uow.ran, uow.failed)
			}
		})
	}
}

func TestReconcile_DependencyFailuresPropagate(t *testing.T) {
	cases := map[string]func(w *overageWorld){
		"overage find": func(w *overageWorld) { w.reconcile.Overages = failingFindOverages{w.Overages} },
		"overage save": func(w *overageWorld) {
			w.reconcile.Overages = failingOverageRepo{CountOverageRepo: w.Overages, failSave: true}
		},
		"bin find":       func(w *overageWorld) { w.reconcile.Locations = failingLocations{w.Locations} },
		"stock next id":  func(w *overageWorld) { w.reconcile.Stock = &failingStockRepo{delegate: w.Stock, failNextID: true} },
		"stock save":     func(w *overageWorld) { w.reconcile.Stock = &failingStockRepo{delegate: w.Stock, failSave: true} },
		"event publish":  func(w *overageWorld) { w.reconcile.Events = failingEvents{} },
		"level tracking": func(w *overageWorld) { w.reconcile.Levels.Ledger = failingLedger{} },
	}
	for name, mutate := range cases {
		for _, d := range []stock.OverageDecision{stock.DecisionApprove, stock.DecisionReject} {
			if d == stock.DecisionReject && name != "overage find" && name != "overage save" && name != "event publish" {
				continue
			}
			t.Run(name+"/"+string(d), func(t *testing.T) {
				w := newOverageWorld(t)
				w.stowLoose(t, "SKU-1", 10, "")
				id := w.countWith(t, 15, line("SKU-1", "", 15)).Overages[0].ID()
				// An own emitter so the mutation does not leak into the world's.
				lv := *w.Levels
				w.reconcile.Levels = &lv
				mutate(w)
				if _, err := w.decide(t, id, d, "", ""); !errors.Is(err, errFake) {
					t.Fatalf("err = %v, want errFake", err)
				}
			})
		}
	}
}

type failingFindOverages struct{ ports.CountOverageRepo }

func (failingFindOverages) FindByID(context.Context, string) (*stock.CountOverage, error) {
	return nil, errFake
}

type failingLocations struct{ ports.LocationRepo }

func (failingLocations) FindByID(context.Context, shared.BinId) (*location.Bin, error) {
	return nil, errFake
}

func TestReconcile_ConcurrentDecisionIsAConcurrentModification(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	id := w.countWith(t, 15, line("SKU-1", "", 15)).Overages[0].ID()
	// Another writer decides the overage between our load and our save.
	w.reconcile.Overages = racingOverages{CountOverageRepo: w.Overages, rival: func(o *stock.CountOverage) {
		other, _ := w.Overages.FindByID(context.Background(), o.ID())
		_ = other.Reject("rival", w.Clock.Now())
		_ = w.Overages.Save(context.Background(), other)
	}}

	if _, err := w.decide(t, id, stock.DecisionReject, "", ""); !errors.Is(err, usecases.ErrConcurrentModification) {
		t.Fatalf("err = %v, want ErrConcurrentModification", err)
	}
}

type racingOverages struct {
	ports.CountOverageRepo
	rival func(*stock.CountOverage)
}

func (r racingOverages) FindByID(ctx context.Context, id string) (*stock.CountOverage, error) {
	o, err := r.CountOverageRepo.FindByID(ctx, id)
	if o != nil {
		r.rival(o)
	}
	return o, err
}

func TestReconcile_WithoutLevelsOrPlacement_StillBooks(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	id := w.countWith(t, 15, line("SKU-1", "", 15)).Overages[0].ID()
	w.reconcile.Levels, w.reconcile.Placement = nil, nil
	levels := len(w.levelEvents())

	if _, err := w.decide(t, id, stock.DecisionApprove, "", ""); err != nil {
		t.Fatal(err)
	}
	if w.usable(t, "SKU-1") != 15 || len(w.levelEvents()) != levels {
		t.Fatalf("usable %d level events %d (was %d)", w.usable(t, "SKU-1"), len(w.levelEvents()), levels)
	}
}

// --- ListCountOverages -------------------------------------------------------

func TestListCountOverages_FiltersByStateAndBinOldestFirst(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	first := w.countWith(t, 12, line("SKU-1", "", 12)).Overages[0]
	w.Clock.Advance(1)
	second := w.countWith(t, 14, line("SKU-1", "", 14)).Overages[0]
	if _, err := w.decide(t, first.ID(), stock.DecisionReject, "", ""); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	open, _ := w.list.Execute(ctx, stock.OverageQuery{State: stock.OverageOpen})
	rejected, _ := w.list.Execute(ctx, stock.OverageQuery{State: stock.OverageRejected})
	all, _ := w.list.Execute(ctx, stock.OverageQuery{BinID: ovBin})
	other, _ := w.list.Execute(ctx, stock.OverageQuery{BinID: lvBinB})
	if len(open) != 1 || open[0].ID() != second.ID() || len(rejected) != 1 || rejected[0].ID() != first.ID() || len(all) != 2 || len(other) != 0 {
		t.Fatalf("open %d rejected %d all %d other %d", len(open), len(rejected), len(all), len(other))
	}
	if all[0].ID() != first.ID() || all[1].ID() != second.ID() {
		t.Fatalf("order = %s, %s: want oldest first", all[0].ID(), all[1].ID())
	}
	page, _ := w.list.Execute(ctx, stock.OverageQuery{Limit: 1})
	next, _ := w.list.Execute(ctx, stock.OverageQuery{After: &stock.OveragePageAfter{DetectedAt: page[0].DetectedAt(), ID: page[0].ID()}})
	if len(page) != 1 || len(next) != 1 || next[0].ID() != second.ID() {
		t.Fatalf("keyset paging: page %d next %v", len(page), next)
	}
}

func TestListCountOverages_Get(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")
	o := w.countWith(t, 12).Overages[0]
	if got, err := w.list.Get(context.Background(), o.ID()); err != nil || got.ID() != o.ID() {
		t.Fatalf("get = %v %v", got, err)
	}
	if _, err := w.list.Get(context.Background(), "co-nope"); !errors.Is(err, usecases.ErrCountOverageNotFound) {
		t.Fatalf("unknown = %v", err)
	}
	w.list.Overages = failingFindOverages{w.Overages}
	if _, err := w.list.Get(context.Background(), o.ID()); !errors.Is(err, errFake) {
		t.Fatalf("repo failure = %v", err)
	}
}

func TestRunCycleCount_SurplusBeyondInt32IsRefusedAndNothingIsRecorded(t *testing.T) {
	w := newOverageWorld(t)
	w.stowLoose(t, "SKU-1", 10, "")

	_, err := w.count.Execute(context.Background(), ovBin, shared.Quantity(10+math.MaxInt32+1))
	if !errors.Is(err, usecases.ErrCountQuantityTooLarge) {
		t.Fatalf("err = %v, want ErrCountQuantityTooLarge", err)
	}
	if all, _ := w.Overages.List(context.Background(), stock.OverageQuery{}); len(all) != 0 || w.named("CycleCountCompleted") != 0 {
		t.Fatalf("a refused count left %d overages, %d completions", len(all), w.named("CycleCountCompleted"))
	}
	// The largest surplus that fits is recorded.
	if _, err := w.count.Execute(context.Background(), ovBin, shared.Quantity(10+math.MaxInt32)); err != nil {
		t.Fatalf("a surplus of MaxInt32 must be recorded: %v", err)
	}
}
