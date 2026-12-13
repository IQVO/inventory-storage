package usecases_test

import (
	"context"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/container"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// Every stow takes the staged row lock BEFORE it writes a bin (ADR 0058,
// reviewer F6): two stows that took them in opposite orders could deadlock.

type lockOrder struct{ steps []string }

type orderedStaged struct {
	ports.StagedStockRepo
	order *lockOrder
}

func (o orderedStaged) Lock(ctx context.Context, sku shared.SKU, owner shared.OwnerRef) (*stock.StagedStock, error) {
	o.order.steps = append(o.order.steps, "staged")
	return o.StagedStockRepo.Lock(ctx, sku, owner)
}

type orderedBins struct {
	ports.LocationRepo
	order *lockOrder
}

func (o orderedBins) Save(ctx context.Context, b *location.Bin) error {
	o.order.steps = append(o.order.steps, "bins")
	return o.LocationRepo.Save(ctx, b)
}

func firstOf(steps []string) string {
	if len(steps) == 0 {
		return ""
	}
	return steps[0]
}

func TestFillTote_LocksTheStagedRowBeforeItWritesTheBin(t *testing.T) {
	w := newTW()
	w.bin(t, decant, "WH1", 100, container.HandlingUnknown)
	if _, _, err := w.Register.Execute(ctx, "TOTE-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Stow.Execute(ctx, "TOTE-1", decant); err != nil {
		t.Fatal(err)
	}
	order := &lockOrder{}
	w.Fill.Staged = &usecases.StagedDraw{Repo: orderedStaged{memory.NewStagedStockRepo(), order}}
	w.Fill.Locations = orderedBins{w.Locations, order}
	if _, err := w.Fill.Execute(ctx, usecases.FillToteCommand{LPN: "TOTE-1", SKU: "SKU-1", Quantity: 2}); err != nil {
		t.Fatal(err)
	}
	if firstOf(order.steps) != "staged" {
		t.Fatalf("lock order %v, want the staged row first", order.steps)
	}
}

func TestStowStock_LocksTheStagedRowBeforeItWritesTheBin(t *testing.T) {
	e := newEnv()
	seedBin(t, e, mustBinID(t, "A-1-1"), 10)
	order := &lockOrder{}
	uc := &usecases.StowStock{Stock: e.Stock, Locations: orderedBins{e.Locations, order}, Events: e.Events, Clock: e.Clock,
		Staged: &usecases.StagedDraw{Repo: orderedStaged{memory.NewStagedStockRepo(), order}}}
	if _, err := uc.Execute(ctx, "SKU-1", mustQty(t, 2), mustBinID(t, "A-1-1")); err != nil {
		t.Fatal(err)
	}
	if firstOf(order.steps) != "staged" {
		t.Fatalf("lock order %v, want the staged row first", order.steps)
	}
}
