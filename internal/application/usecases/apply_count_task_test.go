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
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

const bookBin = shared.BinId("WH1-STOR-AMB-A01-01-01-A")

type booking struct {
	uc    *usecases.ApplyCountTask
	tasks *memory.CountTaskRepo
	stock *memory.StockRepo
}

// newBooking holds 5 of SKU-A and 5 of SKU-B in one bin and an OPEN task
// "ct-x" for sku (empty: the whole bin) that recorded version.
func newBooking(t *testing.T, sku shared.SKU, version *int64) booking {
	t.Helper()
	ctx := context.Background()
	stocks, locations, published := memory.NewStockRepo(), memory.NewLocationRepo(), events.NewBufferedPublisher()
	for id, s := range map[string]shared.SKU{"u-a": "SKU-A", "u-b": "SKU-B"} {
		u, err := stock.NewStockUnit(id, s, bookBin, 5)
		if err != nil {
			t.Fatal(err)
		}
		if err := stocks.Save(ctx, u); err != nil {
			t.Fatal(err)
		}
	}
	tasks := memory.NewCountTaskRepo(locations)
	now := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	task, err := countdom.NewTask(countdom.Record{ID: "ct-x", SiteID: "WH1", BinID: bookBin, SKU: sku, Reason: countdom.ReasonManual, DueAt: now, LevelVersion: version})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.Insert(ctx, task); err != nil {
		t.Fatal(err)
	}
	clock := memory.NewFixedClock(now)
	programme := &usecases.CountTasks{
		Tasks: tasks, Policies: memory.NewCountPolicyRepo(), Locations: locations, Stock: stocks,
		Events: published, Clock: clock, Versions: memory.NewBinLevelLedger(stocks),
	}
	return booking{tasks: tasks, stock: stocks, uc: &usecases.ApplyCountTask{
		Count:           &usecases.RunCycleCount{Stock: stocks, Events: published, Clock: clock, Tasks: programme, ExactShortfall: true, Allocations: memory.NewReservationRepo()},
		Tasks:           programme,
		ProcessedEvents: memory.NewProcessedEventRepo(),
	}}
}

func countOf(n int) usecases.CountTaskCompletion {
	return usecases.CountTaskCompletion{EventID: "e1", TaskID: "t1", CountRef: "ct-x", FromBin: bookBin.String(), Counted: &n}
}

func (b booking) located(t *testing.T) map[shared.SKU]int {
	t.Helper()
	units, err := b.stock.FindByBin(context.Background(), bookBin)
	if err != nil {
		t.Fatal(err)
	}
	out := map[shared.SKU]int{}
	for _, u := range units {
		if u.State() != stock.StateUnlocated {
			out[u.SKU()] += u.Quantity().Int()
		}
	}
	return out
}

func TestApplyCountTask_ASKUCountLeavesTheOtherSKUsAlone(t *testing.T) {
	v := int64(0)
	b := newBooking(t, "SKU-B", &v)
	got, err := b.uc.Execute(context.Background(), countOf(3))
	if err != nil || got != usecases.CountBooked {
		t.Fatalf("got %v, %v", got, err)
	}
	if l := b.located(t); l["SKU-A"] != 5 || l["SKU-B"] != 3 {
		t.Fatalf("located = %v, want SKU-A 5, SKU-B 3", l)
	}
}

func TestApplyCountTask_ATaskWithoutARecordedVersionIsRecounted(t *testing.T) {
	b := newBooking(t, "", nil)
	got, err := b.uc.Execute(context.Background(), countOf(0))
	if err != nil || got != usecases.CountRecountNeeded {
		t.Fatalf("got %v, %v", got, err)
	}
	open, err := b.tasks.FindOpenByBin(context.Background(), bookBin)
	if err != nil || open == nil || open.Record().ID == "ct-x" || open.Record().LevelVersion == nil {
		t.Fatalf("successor = %+v, %v", open, err)
	}
}

func TestApplyCountTask_AClosedTaskIsLeftAlone(t *testing.T) {
	v := int64(0)
	b := newBooking(t, "", &v)
	if _, err := b.uc.Execute(context.Background(), countOf(10)); err != nil {
		t.Fatal(err)
	}
	again := countOf(0)
	again.EventID = "e2"
	got, err := b.uc.Execute(context.Background(), again)
	if err != nil || got != usecases.CountAlreadyClosed {
		t.Fatalf("got %v, %v", got, err)
	}
}

func TestApplyCountTask_RefusesWhatCanNeverBeBooked(t *testing.T) {
	v := int64(0)
	for name, mutate := range map[string]func(*usecases.CountTaskCompletion){
		"no count_ref": func(c *usecases.CountTaskCompletion) { c.CountRef = "" },
		"unknown task": func(c *usecases.CountTaskCompletion) { c.CountRef = "ct-none" },
		"no quantity":  func(c *usecases.CountTaskCompletion) { c.Counted = nil },
		"negative":     func(c *usecases.CountTaskCompletion) { n := -1; c.Counted = &n },
		"another bin":  func(c *usecases.CountTaskCompletion) { c.FromBin = "WH1-STOR-AMB-A01-01-01-B" },
		"another sku":  func(c *usecases.CountTaskCompletion) { c.SKU = "SKU-Z" },
	} {
		in := countOf(1)
		mutate(&in)
		if _, err := newBooking(t, "", &v).uc.Execute(context.Background(), in); !errors.Is(err, usecases.ErrMalformedCountTask) {
			t.Errorf("%s: err = %v, want malformed", name, err)
		}
	}
}
