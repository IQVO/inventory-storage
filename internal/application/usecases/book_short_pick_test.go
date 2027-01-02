package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/events"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	countdom "github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

const otherBin = shared.BinId("WH1-STOR-AMB-A01-01-01-B")

var shortAt = time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)

type shortWorld struct {
	uc        *usecases.ApplyPickShort
	stock     *memory.StockRepo
	bins      *memory.LocationRepo
	res       *memory.ReservationRepo
	tasks     *memory.CountTaskRepo
	ledger    *memory.BinLevelLedger
	published *events.BufferedPublisher
}

// newShortWorld has two empty bins of site WH1 with the short-pick trigger on.
func newShortWorld(t *testing.T, exact bool) shortWorld {
	t.Helper()
	ctx := context.Background()
	w := shortWorld{
		stock: memory.NewStockRepo(), bins: memory.NewLocationRepo(), res: memory.NewReservationRepo(),
		published: events.NewBufferedPublisher(),
	}
	policies := memory.NewCountPolicyRepo()
	for _, id := range []shared.BinId{bookBin, otherBin} {
		bin, err := location.NewBin(id, 100)
		must(t, err)
		must(t, w.bins.Save(ctx, bin))
		p := countdom.DefaultPolicy(bin.EffectiveSite())
		p.ShortPickRecount = true
		must(t, policies.Save(ctx, p))
	}
	w.tasks, w.ledger = memory.NewCountTaskRepo(w.bins), memory.NewBinLevelLedger(w.stock)
	clock := memory.NewFixedClock(shortAt)
	programme := &usecases.CountTasks{
		Tasks: w.tasks, Policies: policies, Locations: w.bins, Stock: w.stock,
		Events: w.published, Clock: clock, Versions: w.ledger, ExactShortfall: exact,
	}
	levels := &usecases.BinLevelEmitter{Ledger: w.ledger, Locations: w.bins, Events: w.published, Clock: clock, Counts: programme}
	w.uc = &usecases.ApplyPickShort{
		Tasks: programme, ProcessedEvents: memory.NewProcessedEventRepo(),
		Book: &usecases.BookShortPick{
			Stock: w.stock, Locations: w.bins, Reservations: w.res, Allocations: w.res,
			Events: w.published, Clock: clock, Levels: levels,
		},
	}
	return w
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// unit stows onHand eaches of SKU-A, reserved of them reserved.
func (w shortWorld) unit(t *testing.T, id string, bin shared.BinId, onHand, reserved shared.Quantity) *stock.StockUnit {
	t.Helper()
	ctx := context.Background()
	u, err := stock.NewStockUnit(id, "SKU-A", bin, onHand)
	must(t, err)
	must(t, u.Reserve(reserved))
	must(t, w.stock.Save(ctx, u))
	b, err := w.bins.FindByID(ctx, bin)
	must(t, err)
	must(t, b.Occupy(onHand))
	must(t, w.bins.Save(ctx, b))
	return u
}

// reserve records an ACTIVE reservation of order-1 line 1.
func (w shortWorld) reserve(t *testing.T, id string, allocations ...reservation.Allocation) {
	t.Helper()
	var total shared.Quantity
	for _, a := range allocations {
		total += a.Quantity
	}
	line := 1
	res, err := reservation.NewForLine(id, "SKU-A", total, "order-1", &line, allocations, shortAt, time.Hour)
	must(t, err)
	must(t, w.res.Save(context.Background(), res))
}

func from(unit string, bin shared.BinId, n shared.Quantity) reservation.Allocation {
	return reservation.Allocation{StockUnitID: unit, BinID: bin, Quantity: n}
}

// planned is 10 on hand in bookBin, 5 of them reserved for the line.
func planned(t *testing.T, exact bool) shortWorld {
	t.Helper()
	w := newShortWorld(t, exact)
	w.unit(t, "u-1", bookBin, 10, 5)
	w.reserve(t, "res-1", from("u-1", bookBin, 5))
	return w
}

func report(picked int) usecases.PickShort {
	line := 1
	return usecases.PickShort{
		EventID: "e1", OrderRef: "order-1", LineNo: &line, Bin: bookBin.String(), SKU: "SKU-A", Picked: picked,
	}
}

func (w shortWorld) run(t *testing.T, in usecases.PickShort) usecases.PickShortResult {
	t.Helper()
	got, err := w.uc.Execute(context.Background(), in)
	must(t, err)
	return got
}

// ledgerOf is on hand, reserved and the bin's occupancy for one unit.
func (w shortWorld) ledgerOf(t *testing.T, unit string) [3]int {
	t.Helper()
	ctx := context.Background()
	u, err := w.stock.FindByID(ctx, unit)
	must(t, err)
	b, err := w.bins.FindByID(ctx, u.BinID())
	must(t, err)
	return [3]int{u.Quantity().Int(), u.Reserved().Int(), b.Occupied().Int()}
}

func (w shortWorld) reservation(t *testing.T, id string) (reservation.Status, int) {
	t.Helper()
	res, err := w.res.FindByID(context.Background(), id)
	must(t, err)
	return res.Status(), res.Quantity().Int()
}

func (w shortWorld) pickedEaches() int {
	n := 0
	for _, e := range w.published.Events() {
		if p, ok := e.(shared.StockPicked); ok {
			n += p.Quantity.Int()
		}
	}
	return n
}

func TestShortPick_BooksTheUnitsPickedAndKeepsTheRestReserved(t *testing.T) {
	for name, exact := range map[string]bool{"exact": true, "unit": false} {
		t.Run(name, func(t *testing.T) {
			w := planned(t, exact)
			got := w.run(t, report(3))
			if got.Booked != 3 || got.Unbooked != 0 {
				t.Fatalf("result = %+v", got)
			}
			if l := w.ledgerOf(t, "u-1"); l != [3]int{7, 2, 7} {
				t.Fatalf("on hand, reserved, occupied = %v", l)
			}
			if s, q := w.reservation(t, "res-1"); s != reservation.StatusActive || q != 2 {
				t.Fatalf("reservation %s %d", s, q)
			}
			if n := w.pickedEaches(); n != 3 {
				t.Fatalf("StockPicked eaches = %d", n)
			}
			if (got.Outcome == usecases.ShortRaised) != exact {
				t.Fatalf("outcome = %s", got.Outcome)
			}
		})
	}
}

// The count task must record the level the booking left, or the floor count
// would complete as RECOUNT_NEEDED.
func TestShortPick_TheCountTaskIsRaisedAfterTheBooking(t *testing.T) {
	w := planned(t, true)
	w.run(t, report(3))
	ctx := context.Background()
	task, err := w.tasks.FindOpenByBin(ctx, bookBin)
	must(t, err)
	now, err := w.ledger.BinVersion(ctx, bookBin)
	must(t, err)
	if task == nil || task.Record().LevelVersion == nil || *task.Record().LevelVersion != now || now == 0 {
		t.Fatalf("task %+v, bin version %d", task, now)
	}
}

func TestShortPick_ARedeliveryBooksNothingMore(t *testing.T) {
	w := planned(t, true)
	w.run(t, report(3))
	got := w.run(t, report(3))
	if got.Outcome != usecases.ShortDuplicate || got.Booked != 0 {
		t.Fatalf("result = %+v", got)
	}
	if l := w.ledgerOf(t, "u-1"); l != [3]int{7, 2, 7} {
		t.Fatalf("ledger = %v", l)
	}
}

func TestShortPick_NothingPickedBooksNothing(t *testing.T) {
	w := planned(t, true)
	got := w.run(t, report(0))
	if got.Booked != 0 || got.Unbooked != 0 || got.Outcome != usecases.ShortRaised {
		t.Fatalf("result = %+v", got)
	}
	if l := w.ledgerOf(t, "u-1"); l != [3]int{10, 5, 10} {
		t.Fatalf("ledger = %v", l)
	}
}

func TestShortPick_EveryReservedEachPickedConfirms(t *testing.T) {
	w := planned(t, true)
	got := w.run(t, report(7))
	if got.Booked != 5 || got.Unbooked != 2 {
		t.Fatalf("result = %+v", got)
	}
	if s, _ := w.reservation(t, "res-1"); s != reservation.StatusConfirmed {
		t.Fatalf("status %s", s)
	}
	if l := w.ledgerOf(t, "u-1"); l != [3]int{5, 0, 5} {
		t.Fatalf("ledger = %v", l)
	}
}

// A report that names no reservation it can be sure of leaves the ledger
// alone, and still asks for the count.
func TestShortPick_UnmatchedReportsAreNotBooked(t *testing.T) {
	two, one := 2, 1
	for name, edit := range map[string]func(*usecases.PickShort){
		"no order":    func(in *usecases.PickShort) { in.OrderRef = "" },
		"other order": func(in *usecases.PickShort) { in.OrderRef = "order-2" },
		"other line":  func(in *usecases.PickShort) { in.LineNo = &two },
		"other sku":   func(in *usecases.PickShort) { in.SKU = "SKU-B"; in.LineNo = &one },
		"other bin":   func(in *usecases.PickShort) { in.Bin = otherBin.String() },
	} {
		t.Run(name, func(t *testing.T) {
			w := planned(t, true)
			in := report(3)
			edit(&in)
			got := w.run(t, in)
			if got.Booked != 0 || got.Unbooked != 3 || got.Outcome != usecases.ShortRaised {
				t.Fatalf("result = %+v", got)
			}
			if l := w.ledgerOf(t, "u-1"); l != [3]int{10, 5, 10} {
				t.Fatalf("ledger = %v", l)
			}
		})
	}
}

func TestShortPick_AResolvedOrExpiredReservationIsNotBooked(t *testing.T) {
	for name, edit := range map[string]func(*testing.T, shortWorld){
		"revoked": func(t *testing.T, w shortWorld) {
			res, err := w.res.FindByID(context.Background(), "res-1")
			must(t, err)
			must(t, res.Revoke())
		},
		"expired": func(_ *testing.T, w shortWorld) {
			w.uc.Book.Clock = memory.NewFixedClock(shortAt.Add(2 * time.Hour))
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := planned(t, true)
			edit(t, w)
			if got := w.run(t, report(3)); got.Booked != 0 || got.Unbooked != 3 {
				t.Fatalf("result = %+v", got)
			}
		})
	}
}

// A line held over two bins carries no per-bin picked quantity, so where the
// picked units came from is unknown: nothing is booked.
func TestShortPick_ALineOverTwoBinsIsNotBooked(t *testing.T) {
	w := newShortWorld(t, true)
	w.unit(t, "u-1", bookBin, 4, 3)
	w.unit(t, "u-2", otherBin, 4, 2)
	w.reserve(t, "res-1", from("u-1", bookBin, 3), from("u-2", otherBin, 2))
	if got := w.run(t, report(3)); got.Booked != 0 || got.Unbooked != 3 {
		t.Fatalf("result = %+v", got)
	}
	if l := w.ledgerOf(t, "u-1"); l != [3]int{4, 3, 4} {
		t.Fatalf("ledger = %v", l)
	}
}

// Eaches a cycle count already wrote off as UNLOCATED are not drawn again.
func TestShortPick_SkipsAnUnlocatedUnit(t *testing.T) {
	w := newShortWorld(t, true)
	lost := w.unit(t, "u-1", bookBin, 3, 3)
	lost.MarkUnlocated()
	w.unit(t, "u-2", bookBin, 2, 2)
	w.reserve(t, "res-1", from("u-1", bookBin, 3), from("u-2", bookBin, 2))
	if got := w.run(t, report(3)); got.Booked != 2 || got.Unbooked != 1 {
		t.Fatalf("result = %+v", got)
	}
	if u, err := w.stock.FindByID(context.Background(), "u-1"); err != nil || u.State() != stock.StateUnlocated {
		t.Fatalf("unit %+v %v", u, err)
	}
}

// A sealed case is only booked whole (ADR 0045).
func TestShortPick_BooksWholeSealedCasesOnly(t *testing.T) {
	w := newShortWorld(t, true)
	for _, id := range []string{"c-1", "c-2"} {
		w.unit(t, id, bookBin, 6, 6).WithOwnership("", stock.PackSealedCase)
	}
	w.reserve(t, "res-1", from("c-1", bookBin, 6), from("c-2", bookBin, 6))
	if got := w.run(t, report(8)); got.Booked != 6 || got.Unbooked != 2 {
		t.Fatalf("result = %+v", got)
	}
	if u, err := w.stock.FindByID(context.Background(), "c-2"); err != nil || u.Quantity() != 6 {
		t.Fatalf("second case %+v %v", u, err)
	}
}

func TestShortPick_AnImpossibleQuantityOrLineIsMalformed(t *testing.T) {
	zero := 0
	for name, edit := range map[string]func(*usecases.PickShort){
		"negative quantity": func(in *usecases.PickShort) { in.Picked = -1 },
		"line zero":         func(in *usecases.PickShort) { in.LineNo = &zero },
	} {
		w := planned(t, true)
		in := report(3)
		edit(&in)
		if _, err := w.uc.Execute(context.Background(), in); !errors.Is(err, usecases.ErrMalformedPickShort) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
