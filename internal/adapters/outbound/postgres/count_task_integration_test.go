//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// The count programme's repositories (ADR 0063) against a REAL Postgres.

var countBase = time.Date(2026, 12, 26, 9, 0, 0, 0, time.UTC)

func pgTask(t *testing.T, id string, bin shared.BinId, at time.Time) *count.Task {
	t.Helper()
	task, err := count.NewTask(count.Record{ID: id, SiteID: "WH1", BinID: bin, SKU: "SKU-1", Reason: count.ReasonManual,
		DueAt: at.Add(time.Hour), Blind: true, RaisedAt: at})
	if err != nil {
		t.Fatal(err)
	}
	return task
}

func TestCountTasks_OneOpenPerBinEvenConcurrently(t *testing.T) {
	repo := postgres.NewCountTaskRepo(outboxDB(t))
	ctx := context.Background()
	var inserted atomic.Int32
	var wg sync.WaitGroup
	for i := range 8 {
		task := pgTask(t, "ct-"+string(rune('a'+i)), "B1", countBase)
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := repo.Insert(ctx, task)
			if err != nil {
				t.Error(err)
			}
			if ok {
				inserted.Add(1)
			}
		}()
	}
	wg.Wait()
	if inserted.Load() != 1 {
		t.Fatalf("inserted %d open tasks for one bin, want 1", inserted.Load())
	}
}

func TestCountTasks_RoundTripCompletionAndList(t *testing.T) {
	repo := postgres.NewCountTaskRepo(outboxDB(t))
	ctx := context.Background()
	for i, bin := range []shared.BinId{"B1", "B2", "B3"} {
		if ok, err := repo.Insert(ctx, pgTask(t, "ct-"+bin.String(), bin, countBase.Add(time.Duration(i)*time.Minute))); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	task, err := repo.FindOpenByBin(ctx, "B1")
	if err != nil || task == nil {
		t.Fatal(task, err)
	}
	if r := task.Record(); r.ID != "ct-B1" || r.SKU != "SKU-1" || !r.Blind || !r.RaisedAt.Equal(countBase) || !r.DueAt.Equal(countBase.Add(time.Hour)) {
		t.Fatalf("round trip: %+v", r)
	}
	stale, _ := repo.FindByID(ctx, "ct-B1")
	if err := task.Complete(count.OutcomeShort, countBase.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := repo.Update(ctx, task); err != nil {
		t.Fatal(err)
	}
	_ = stale.Complete(count.OutcomeOver, countBase)
	if err := repo.Update(ctx, stale); !errors.Is(err, usecases.ErrConcurrentModification) {
		t.Fatalf("stale update: %v", err)
	}
	if open, err := repo.FindOpenByBin(ctx, "B1"); open != nil || err != nil {
		t.Fatalf("completed task still open: %v %v", open, err)
	}
	if missing, err := repo.FindByID(ctx, "nope"); missing != nil || err != nil {
		t.Fatalf("unknown id: %v %v", missing, err)
	}
	got, err := repo.List(ctx, count.Query{SiteID: "WH1", State: count.StateOpen, Limit: 1,
		After: &count.PageAfter{RaisedAt: countBase.Add(time.Minute), ID: "ct-B2"}})
	if err != nil || len(got) != 1 || got[0].Record().ID != "ct-B3" {
		t.Fatalf("list after ct-B2: %v %v", got, err)
	}
	done, err := repo.List(ctx, count.Query{BinID: "B1"})
	if err != nil || len(done) != 1 || done[0].Record().Outcome != count.OutcomeShort || done[0].Record().ClosedAt.IsZero() {
		t.Fatalf("list B1: %v %v", done, err)
	}
}

func TestCountTasks_DueBinsFollowSiteOccupancyAndHistory(t *testing.T) {
	pool := outboxDB(t)
	repo, bins := postgres.NewCountTaskRepo(pool), postgres.NewLocationRepo(pool)
	ctx := context.Background()
	save := func(id shared.BinId, occupied int) {
		bin := location.RehydrateBin(id, 10, shared.Quantity(occupied), 1)
		if err := bins.Save(ctx, bin); err != nil {
			t.Fatal(err)
		}
	}
	const due, empty, counted, tasked, other = shared.BinId("WH1-S-A-A01-01-01-A"), shared.BinId("WH1-S-A-A01-01-01-B"),
		shared.BinId("WH1-S-A-A01-01-01-C"), shared.BinId("WH1-S-A-A01-01-01-D"), shared.BinId("WH2-S-A-A01-01-01-A")
	save(due, 1)
	save(empty, 0)
	save(counted, 1)
	save(tasked, 1)
	save(other, 1)
	save("WH1-short", 1)
	if err := repo.MarkCounted(ctx, counted, countBase.Add(-48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := repo.MarkCounted(ctx, counted, countBase); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Insert(ctx, pgTask(t, "ct-open", tasked, countBase.Add(-48*time.Hour))); err != nil {
		t.Fatal(err)
	}
	got, err := repo.DueBins(ctx, "WH1", countBase.Add(-24*time.Hour), 10)
	if err != nil || !slices.Equal(got, []shared.BinId{due}) {
		t.Fatalf("due bins = %v %v, want %v", got, err, due)
	}
}

func TestCountPolicies_UpsertAndCadenceList(t *testing.T) {
	repo := postgres.NewCountPolicyRepo(outboxDB(t))
	ctx := context.Background()
	if _, ok, err := repo.Find(ctx, "WH1"); ok || err != nil {
		t.Fatal(ok, err)
	}
	two := 2
	p := count.DefaultPolicy("WH1")
	p.LowAfterPickThreshold, p.OverageRecount = &two, true
	if err := repo.Save(ctx, p); err != nil {
		t.Fatal(err)
	}
	if list, err := repo.ListCadence(ctx); len(list) != 0 || err != nil {
		t.Fatal(list, err)
	}
	p.LowAfterPickThreshold, p.CadenceIntervalHours, p.ObservationRecount = nil, 24, true
	p.ShortPickRecount = true
	if err := repo.Save(ctx, p); err != nil {
		t.Fatal(err)
	}
	got, ok, err := repo.Find(ctx, "WH1")
	if !ok || err != nil || got != p {
		t.Fatalf("find = %+v %v %v, want %+v", got, ok, err, p)
	}
	if list, err := repo.ListCadence(ctx); err != nil || len(list) != 1 || list[0] != p {
		t.Fatal(list, err)
	}
}

// Booking a floor count (ADR 0066): the raise-time level version and the
// RECOUNT_NEEDED outcome persist, and the bin version grows with each change.
func TestCountTasks_LevelVersionAndRecountOutcome(t *testing.T) {
	pool := outboxDB(t)
	repo, ledger := postgres.NewCountTaskRepo(pool), postgres.NewBinLevelLedger(pool)
	ctx := context.Background()

	if v, err := ledger.BinVersion(ctx, "B1"); v != 0 || err != nil {
		t.Fatal(v, err)
	}
	for _, sku := range []shared.SKU{"SKU-1", "SKU-1", "SKU-2"} {
		if _, err := ledger.Advance(ctx, "B1", sku, ""); err != nil {
			t.Fatal(err)
		}
	}
	version, err := ledger.BinVersion(ctx, "B1")
	if version != 3 || err != nil {
		t.Fatal(version, err)
	}

	rec := pgTask(t, "ct-v", "B1", countBase).Record()
	rec.LevelVersion = &version
	if ok, err := repo.Insert(ctx, count.Rehydrate(rec)); !ok || err != nil {
		t.Fatal(ok, err)
	}
	task, err := repo.FindByID(ctx, "ct-v")
	if err != nil || task.Record().LevelVersion == nil || *task.Record().LevelVersion != 3 {
		t.Fatalf("round trip: %+v %v", task, err)
	}
	if err := task.Complete(count.OutcomeRecountNeeded, countBase.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := repo.Update(ctx, task); err != nil {
		t.Fatal(err)
	}
}
