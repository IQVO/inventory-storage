//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/container"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/relocation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
	"github.com/claudioed/inventory-storage/internal/domain/transfer"
)

// pauseAfterFirstBinSave stops right after the first bin save (its row lock
// held) until released.
type pauseAfterFirstBinSave struct {
	ports.LocationRepo
	saved, resume chan struct{}
	done          bool
}

func (r *pauseAfterFirstBinSave) Save(ctx context.Context, bin *location.Bin) error {
	if err := r.LocationRepo.Save(ctx, bin); err != nil {
		return err
	}
	if !r.done {
		r.done = true
		close(r.saved)
		<-r.resume
	}
	return nil
}

// pauseAfterFirstToteSave stops right after the first tote save.
type pauseAfterFirstToteSave struct {
	ports.ToteRepo
	saved, resume chan struct{}
	done          bool
}

func (r *pauseAfterFirstToteSave) Save(ctx context.Context, t *container.Tote) error {
	if err := r.ToteRepo.Save(ctx, t); err != nil {
		return err
	}
	if !r.done {
		r.done = true
		close(r.saved)
		<-r.resume
	}
	return nil
}

// siteBins saves bins at site S1 with the given occupancy each.
func siteBins(t *testing.T, f guardFixture, occupied int, ids ...string) []shared.BinId {
	t.Helper()
	var out []shared.BinId
	for _, raw := range ids {
		id, _ := shared.NewBinId(raw)
		if err := postgres.NewLocationRepo(f.pool).Save(context.Background(), location.RehydrateBinAtSite(id, mustQty(t, 100), shared.Quantity(occupied), "S1", 1)); err != nil {
			t.Fatal(err)
		}
		out = append(out, id)
	}
	return out
}

// awaitBoth waits for two concurrent writers; each may lose the optimistic
// check (409) but none may deadlock.
func awaitBoth(t *testing.T, a, b chan error) {
	t.Helper()
	for name, ch := range map[string]chan error{"first": a, "second": b} {
		select {
		case err := <-ch:
			if err != nil && !errors.Is(err, usecases.ErrConcurrentModification) {
				t.Fatalf("%s writer: %v", name, err)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("%s writer never returned", name)
		}
	}
}

// A fill of tote T in bin B and a stow of T from B to C run together. The
// stow writes bins, then units, then the tote; the fill writes the bin
// before the tote too (ADR 0059), so paused after its tote save it already
// holds B and the stow waits for B holding nothing: no 40P01.
func TestPostgres_FillToteAndStowTote_DoNotDeadlock(t *testing.T) {
	f := newGuardFixture(t)
	ctx := context.Background()
	bins := siteBins(t, f, 5, "S1-T-Z-1-1-1-1", "S1-T-Z-1-1-1-2")
	from, to := bins[0], bins[1]
	sku, _ := shared.NewSKU("IT-TOTE-SKU")
	totes := postgres.NewToteRepo(f.pool)
	tote, err := container.RegisterTote("TT-LPN-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := tote.PlaceIn(from, "S1"); err != nil {
		t.Fatal(err)
	}
	if ok, err := totes.Add(ctx, tote); err != nil || !ok {
		t.Fatalf("add tote: %v %v", ok, err)
	}
	unit, err := stock.NewToteUnit("su-tt-1", sku, from, mustQty(t, 5), "S1", "", "TT-LPN-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.stock.Save(ctx, unit); err != nil {
		t.Fatal(err)
	}

	events := postgres.NewOutboxPublisher(f.pool, stubEncoder{})
	uow := postgres.NewUnitOfWork(f.pool)
	clock := &fixedClock{t: time.Now().UTC()}
	locations := postgres.NewLocationRepo(f.pool)
	pause := &pauseAfterFirstToteSave{ToteRepo: totes, saved: make(chan struct{}), resume: make(chan struct{})}
	fill := &usecases.FillTote{Totes: pause, Stock: f.stock, Locations: locations, Events: events, Clock: clock, UnitOfWork: uow}
	filled := make(chan error, 1)
	go func() {
		_, err := fill.Execute(ctx, usecases.FillToteCommand{LPN: "TT-LPN-1", SKU: sku, Quantity: mustQty(t, 3)})
		filled <- err
	}()
	<-pause.saved

	stow := &usecases.StowTote{Totes: totes, Contents: f.stock, Stock: f.stock, Locations: locations, Events: events, Clock: clock, UnitOfWork: uow}
	stowed := make(chan error, 1)
	go func() {
		_, err := stow.Execute(ctx, "TT-LPN-1", to)
		stowed <- err
	}()
	time.Sleep(500 * time.Millisecond)
	close(pause.resume)
	awaitBoth(t, filled, stowed)
}

// A transfer stow with legs [B2, B1] and a relocation from B1 to B2 run
// together. The relocation writes B1 then B2; the transfer stow writes its
// legs' bins in ascending bin id too (ADR 0059), so paused after its first
// bin save it holds B1 and the relocation waits for B1 holding nothing.
func TestPostgres_StowTransferStockAndRelocateStock_DoNotDeadlock(t *testing.T) {
	f := newGuardFixture(t)
	ctx := context.Background()
	bins := siteBins(t, f, 10, "S1-X-Z-1-1-1-1", "S1-X-Z-1-1-1-2")
	b1, b2 := bins[0], bins[1]
	sku, _ := shared.NewSKU("IT-XFER-SKU")
	unit, err := stock.NewStockUnitAtSite("su-xfer-1", sku, b1, mustQty(t, 10), "S1")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.stock.Save(ctx, unit); err != nil {
		t.Fatal(err)
	}
	receipts := memory.NewTransferReceiptRepo()
	receipt, err := transfer.NewStagedReceipt("TR-1", "TR-1-L1", "S1", sku, "res-tr-1", mustQty(t, 4), mustQty(t, 4), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if err := receipts.Save(ctx, receipt); err != nil {
		t.Fatal(err)
	}

	events := postgres.NewOutboxPublisher(f.pool, stubEncoder{})
	uow := postgres.NewUnitOfWork(f.pool)
	clock := &fixedClock{t: time.Now().UTC()}
	locations := postgres.NewLocationRepo(f.pool)
	pause := &pauseAfterFirstBinSave{LocationRepo: locations, saved: make(chan struct{}), resume: make(chan struct{})}
	xfer := &usecases.StowTransferStock{Receipts: receipts, Stock: f.stock, Locations: pause, Events: events, Clock: clock, UnitOfWork: uow}
	stowed := make(chan error, 1)
	go func() {
		_, err := xfer.Execute(ctx, "TR-1-L1", []usecases.StowBin{{BinID: b2, Quantity: mustQty(t, 2)}, {BinID: b1, Quantity: mustQty(t, 2)}})
		stowed <- err
	}()
	<-pause.saved

	relocate := &usecases.RelocateStock{Stock: f.stock, Locations: locations, Relocations: postgres.NewRelocationRepo(f.pool), Events: events, Clock: clock, UnitOfWork: uow}
	relocated := make(chan error, 1)
	go func() {
		_, err := relocate.Execute(ctx, usecases.RelocateStockCommand{SKU: sku, FromBin: b1, ToBin: b2, Quantity: mustQty(t, 3), Reason: relocation.ReasonManual, SourceRef: "it-xfer"})
		relocated <- err
	}()
	time.Sleep(500 * time.Millisecond)
	close(pause.resume)
	awaitBoth(t, stowed, relocated)
}
