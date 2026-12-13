package usecases_test

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// ResyncBinLevels (ADR 0056): re-emit the current level of every (bin, sku,
// owner) that holds stock or has published a level as BinStockLevelChanged
// with reason RESYNC, in keyset batches, through the ordinary BinLevelEmitter.

const (
	rsBinOtherSite = shared.BinId("WH2-STOR-AMB-A01-01-01-A")
	rsBinNoSite    = shared.BinId("LEGACY-BIN")
)

// resyncTxCounter counts the transactions a run opens.
type resyncTxCounter struct{ n int }

func (u *resyncTxCounter) Execute(ctx context.Context, fn func(ctx context.Context) error) error {
	u.n++
	return fn(ctx)
}

func resyncUC(e levelEnv, uow ports.UnitOfWork, batch int) *usecases.ResyncBinLevels {
	return &usecases.ResyncBinLevels{
		Pairs: e.Levels.Ledger.(ports.LevelPairs), Locations: e.Locations, Levels: e.Levels, UnitOfWork: uow, BatchSize: batch,
	}
}

// saveUnit stores a unit directly, as the ledger would hold it.
func saveUnit(t *testing.T, e levelEnv, id, sku string, bin shared.BinId, qty int, state stock.State, owner shared.OwnerRef) {
	t.Helper()
	u := stock.RehydrateStockUnit(id, mustSKU(t, sku), bin, shared.Quantity(qty), 0, state, 1)
	if owner != "" {
		u = u.WithOwnership(owner, stock.PackLoose)
	}
	if err := e.Stock.Save(context.Background(), u); err != nil {
		t.Fatalf("save unit: %v", err)
	}
}

func resyncEvents(e levelEnv) []shared.BinStockLevelChanged {
	var out []shared.BinStockLevelChanged
	for _, ev := range e.levelEvents() {
		if ev.Reason == shared.BinLevelResync {
			out = append(out, ev)
		}
	}
	return out
}

func TestResyncBinLevels_EmitsOneResyncPerStockedPairInKeyOrder(t *testing.T) {
	e := newLevelEnv(t)
	e.stow(t, "SKU-B", lvBinA, 4) // version 1 consumed by the STOW
	saveUnit(t, e, "u-a", "SKU-A", lvBinA, 3, stock.StateAvailable, "")
	saveUnit(t, e, "u-b", "SKU-A", lvBinB, 2, stock.StateAvailable, "")

	res, err := resyncUC(e, nil, 0).Execute(context.Background(), usecases.ResyncBinLevelsCommand{})
	if err != nil {
		t.Fatalf("resync: %v", err)
	}
	got := resyncEvents(e)
	if len(got) != 3 || res.Emitted != 3 || res.Truncated {
		t.Fatalf("events = %+v, result = %+v; want 3 RESYNC events", got, res)
	}
	assertLevel(t, got[0], wantLevel{bin: lvBinA, sku: "SKU-A", onHand: 3, version: 1, reason: shared.BinLevelResync})
	assertLevel(t, got[1], wantLevel{bin: lvBinA, sku: "SKU-B", onHand: 4, version: 2, reason: shared.BinLevelResync})
	assertLevel(t, got[2], wantLevel{bin: lvBinB, sku: "SKU-A", onHand: 2, version: 1, reason: shared.BinLevelResync})
}

func TestResyncBinLevels_ZeroStockEmitsNothing(t *testing.T) {
	e := newLevelEnv(t)
	saveUnit(t, e, "u-removed", "SKU-A", lvBinA, 0, stock.StateRemoved, "")
	saveUnit(t, e, "u-unlocated", "SKU-B", lvBinA, 5, stock.StateUnlocated, "")
	saveUnit(t, e, "u-held", "SKU-C", lvBinA, 5, stock.StateHeld, "")
	saveUnit(t, e, "u-empty", "SKU-D", lvBinB, 0, stock.StateAvailable, "")

	res, err := resyncUC(e, nil, 0).Execute(context.Background(), usecases.ResyncBinLevelsCommand{})
	if err != nil {
		t.Fatalf("resync: %v", err)
	}
	if n := len(e.levelEvents()); n != 0 || res.Emitted != 0 {
		t.Fatalf("level events = %d, result = %+v; want none", n, res)
	}
}

func TestResyncBinLevels_OneEventPerOwner(t *testing.T) {
	e := newLevelEnv(t)
	saveUnit(t, e, "u-fleet", "SKU-A", lvBinA, 3, stock.StateAvailable, "")
	saveUnit(t, e, "u-s1", "SKU-A", lvBinA, 5, stock.StateAvailable, "seller-1")
	saveUnit(t, e, "u-s1b", "SKU-A", lvBinA, 1, stock.StateAvailable, "seller-1")

	if _, err := resyncUC(e, nil, 0).Execute(context.Background(), usecases.ResyncBinLevelsCommand{}); err != nil {
		t.Fatalf("resync: %v", err)
	}
	got := resyncEvents(e)
	if len(got) != 2 {
		t.Fatalf("events = %+v, want one per owner", got)
	}
	if got[0].OwnerRef != "" || got[0].OnHand.Int() != 3 || got[1].OwnerRef != "seller-1" || got[1].OnHand.Int() != 6 {
		t.Fatalf("events = %+v, want fleet 3 then seller-1 6", got)
	}
}

func TestResyncBinLevels_WalksKeysetBatchesEachInItsOwnTransaction(t *testing.T) {
	e := newLevelEnv(t)
	for i, sku := range []string{"SKU-1", "SKU-2", "SKU-3", "SKU-4", "SKU-5"} {
		saveUnit(t, e, "u-"+sku, sku, lvBinA, i+1, stock.StateAvailable, "")
	}
	uow := &resyncTxCounter{}

	res, err := resyncUC(e, uow, 2).Execute(context.Background(), usecases.ResyncBinLevelsCommand{})
	if err != nil {
		t.Fatalf("resync: %v", err)
	}
	if res.Emitted != 5 || res.Batches != 3 || uow.n != 3 {
		t.Fatalf("result = %+v, transactions = %d; want 5 emitted in 3 batches", res, uow.n)
	}
	seen := map[shared.SKU]bool{}
	for _, ev := range resyncEvents(e) {
		if seen[ev.SKU] {
			t.Fatalf("pair %s emitted twice: the cursor did not advance", ev.SKU)
		}
		seen[ev.SKU] = true
	}
	if len(seen) != 5 {
		t.Fatalf("emitted %d distinct pairs, want 5", len(seen))
	}
}

func TestResyncBinLevels_DefaultBatchIs500(t *testing.T) {
	if usecases.DefaultResyncBatchSize != 500 {
		t.Fatalf("DefaultResyncBatchSize = %d, want 500", usecases.DefaultResyncBatchSize)
	}
}

func TestResyncBinLevels_CapStopsAndReportsTruncation(t *testing.T) {
	e := newLevelEnv(t)
	for i, sku := range []string{"SKU-1", "SKU-2", "SKU-3", "SKU-4", "SKU-5"} {
		saveUnit(t, e, "u-"+sku, sku, lvBinA, i+1, stock.StateAvailable, "")
	}
	res, err := resyncUC(e, nil, 2).Execute(context.Background(), usecases.ResyncBinLevelsCommand{MaxPairs: 3})
	if err != nil {
		t.Fatalf("resync: %v", err)
	}
	if res.Emitted != 3 || !res.Truncated || len(resyncEvents(e)) != 3 {
		t.Fatalf("result = %+v, events = %d; want 3 emitted and truncated", res, len(resyncEvents(e)))
	}
}

func TestResyncBinLevels_CapEqualToThePairCountIsNotATruncation(t *testing.T) {
	e := newLevelEnv(t)
	saveUnit(t, e, "u-1", "SKU-1", lvBinA, 1, stock.StateAvailable, "")
	saveUnit(t, e, "u-2", "SKU-2", lvBinA, 1, stock.StateAvailable, "")
	res, err := resyncUC(e, nil, 2).Execute(context.Background(), usecases.ResyncBinLevelsCommand{MaxPairs: 2})
	if err != nil {
		t.Fatalf("resync: %v", err)
	}
	if res.Emitted != 2 || res.Truncated {
		t.Fatalf("result = %+v, want 2 emitted, not truncated", res)
	}
}

func TestResyncBinLevels_SiteFilterAndUnplaceableBinsAreSkipped(t *testing.T) {
	e := newLevelEnv(t)
	seedBin(t, e.env, rsBinOtherSite, 100)
	seedBin(t, e.env, rsBinNoSite, 100)
	saveUnit(t, e, "u-wh1", "SKU-A", lvBinA, 1, stock.StateAvailable, "")
	saveUnit(t, e, "u-wh2", "SKU-A", rsBinOtherSite, 1, stock.StateAvailable, "")
	saveUnit(t, e, "u-none", "SKU-A", rsBinNoSite, 1, stock.StateAvailable, "")
	saveUnit(t, e, "u-ghost", "SKU-A", "NOT-REGISTERED", 1, stock.StateAvailable, "")

	res, err := resyncUC(e, nil, 0).Execute(context.Background(), usecases.ResyncBinLevelsCommand{Site: "WH1"})
	if err != nil {
		t.Fatalf("resync: %v", err)
	}
	got := resyncEvents(e)
	if len(got) != 1 || got[0].BinID != lvBinA || res.Emitted != 1 || res.Skipped != 3 {
		t.Fatalf("events = %+v, result = %+v; want only the WH1 bin, 3 skipped", got, res)
	}

	all, err := resyncUC(e, nil, 0).Execute(context.Background(), usecases.ResyncBinLevelsCommand{})
	if err != nil {
		t.Fatalf("resync all: %v", err)
	}
	if all.Emitted != 2 || all.Skipped != 2 {
		t.Fatalf("unfiltered result = %+v, want 2 emitted (WH1, WH2) and 2 unplaceable skipped", all)
	}
}

func TestResyncBinLevels_WithoutAnEmitterIsAnError(t *testing.T) {
	e := newLevelEnv(t)
	uc := resyncUC(e, nil, 0)
	uc.Levels = nil
	if _, err := uc.Execute(context.Background(), usecases.ResyncBinLevelsCommand{}); err == nil {
		t.Fatal("resync without a level emitter succeeded")
	}
}

type failingPairs struct{ err error }

func (f failingPairs) ListLevelPairsAfter(context.Context, shared.BinLevelPair, int) ([]shared.BinLevelPair, error) {
	return nil, f.err
}

func TestResyncBinLevels_AListingErrorIsReturned(t *testing.T) {
	e := newLevelEnv(t)
	boom := errors.New("boom")
	uc := resyncUC(e, nil, 0)
	uc.Pairs = failingPairs{err: boom}
	if _, err := uc.Execute(context.Background(), usecases.ResyncBinLevelsCommand{}); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the listing error", err)
	}
}

func TestResyncBinLevels_StopsBetweenBatchesWhenCancelled(t *testing.T) {
	e := newLevelEnv(t)
	saveUnit(t, e, "u-1", "SKU-1", lvBinA, 1, stock.StateAvailable, "")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := resyncUC(e, nil, 1).Execute(ctx, usecases.ResyncBinLevelsCommand{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if n := len(e.levelEvents()); n != 0 {
		t.Fatalf("a cancelled run emitted %d events", n)
	}
}

// A pair that published a non-zero level and later went to zero must be
// re-emitted at 0: a consumer that lost the zero event (retention, a reset
// group, a rebuilt read model) otherwise keeps the stale level forever.
func TestResyncBinLevels_ReEmitsAPairThatWentToZeroAtZero(t *testing.T) {
	e := newLevelEnv(t)
	e.stow(t, "SKU-Z", lvBinA, 4) // live STOW: on_hand 4, version 1
	units, err := e.Stock.FindByBin(context.Background(), lvBinA)
	if err != nil || len(units) == 0 {
		t.Fatalf("find units: %v %d", err, len(units))
	}
	for _, u := range units { // the level drops to 0; the consumer lost that event
		held := stock.RehydrateStockUnit(u.ID(), u.SKU(), u.BinID(), u.Quantity(), 0, stock.StateHeld, 1)
		if err := e.Stock.Save(context.Background(), held); err != nil {
			t.Fatalf("save: %v", err)
		}
	}
	if _, err := resyncUC(e, nil, 0).Execute(context.Background(), usecases.ResyncBinLevelsCommand{}); err != nil {
		t.Fatalf("resync: %v", err)
	}
	got := resyncEvents(e)
	if len(got) != 1 || got[0].OnHand.Int() != 0 || got[0].Version != 2 || got[0].Reason != shared.BinLevelResync {
		t.Fatalf("RESYNC events = %+v; want one level on_hand 0 at version 2", got)
	}
}
