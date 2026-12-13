package usecases_test

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/container"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// The ledger key on every non-fleet path (reviewer F3, F4: mutants M5, M6,
// M7, M8, M11). The row of (SKU, owner) is the one a receipt adds to, a stow
// draws from and a hold moves from; another owner's row is never touched.

func stagedOf(t *testing.T, repo *memory.StagedStockRepo, sku shared.SKU, owner shared.OwnerRef) int {
	t.Helper()
	row, err := repo.Lock(ctx, sku, owner)
	if err != nil {
		t.Fatal(err)
	}
	return row.Quantity()
}

func stage(t *testing.T, repo *memory.StagedStockRepo, sku shared.SKU, owner shared.OwnerRef, n int) {
	t.Helper()
	row, err := repo.Lock(ctx, sku, owner)
	if err != nil {
		t.Fatal(err)
	}
	if err := row.Receive(n); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, row); err != nil {
		t.Fatal(err)
	}
}

// stagedCW is the container world over one ledger: every receipt stages, a
// container stow draws.
func stagedCW() (*cw, *memory.StagedStockRepo, *overdrawMetrics) {
	w := newCW()
	ledger, metrics := memory.NewStagedStockRepo(), &overdrawMetrics{}
	w.Book.Receive = &usecases.ReceiveStock{Events: w.Events, Clock: w.Clock, Staged: ledger}
	w.Stow.Staged = &usecases.StagedDraw{Repo: ledger, Metrics: metrics}
	return w, ledger, metrics
}

func TestBookInboundReceiptLine_StagesTheLinesOwner(t *testing.T) {
	w, ledger, _ := stagedCW()
	w.bookLine(t, "ev-1", 5)
	if got := stagedOf(t, ledger, "SKU-1", "seller-a"); got != 5 {
		t.Fatalf("seller-a staged %d, want 5", got)
	}
	if got := stagedOf(t, ledger, "SKU-1", ""); got != 0 {
		t.Fatalf("fleet staged %d, want 0: the line is seller-a's", got)
	}
}

func TestHoldInboundReceiptLine_ASellersHoldMovesTheSellersStagedUnits(t *testing.T) {
	w := newStagedWorld(t)
	if _, err := w.receive.ExecuteFor(ctx, "SKU-1", "", mustQty(t, 7)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.receive.ExecuteFor(ctx, "SKU-1", "seller-a", mustQty(t, 5)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.hold.Execute(ctx, receivingHold("ce-o1", 5, "QC_PENDING")); err != nil {
		t.Fatal(err)
	}
	if units := w.held.All(); len(units) != 1 || units[0].Quantity().Int() != 5 || len(w.shortfalls()) != 0 {
		t.Fatalf("held %v shortfalls %v, want one unit of 5 and none", units, w.shortfalls())
	}
	if got := w.stagedQty(t, ""); got != 7 {
		t.Fatalf("fleet staged %d, want 7 untouched", got)
	}
}

// A fleet-owned return is not the seller's stock: a seller's hold of the same
// SKU moves nothing.
func TestHoldInboundReceiptLine_AFleetReturnIsNotTheSellersStagedStock(t *testing.T) {
	w := newStagedWorld(t)
	ret := &usecases.BookReturnLine{Receive: w.receive, ProcessedEvents: memory.NewProcessedEventRepo()}
	if _, err := ret.Execute(ctx, usecases.ReturnLine{
		EventID: "ce-r1", DispositionID: "d-1", ReceiptID: "r-1", RmaID: "rma-1", SiteID: "WH1", LineNo: 1,
		SKU: "SKU-1", Quantity: 5, Condition: "Good",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.hold.Execute(ctx, receivingHold("ce-o2", 5, "SUSPECT")); err != nil {
		t.Fatal(err)
	}
	got := w.shortfalls()
	if len(w.held.All()) != 0 || len(got) != 1 || got[0].MovedQuantity != 0 || got[0].ShortfallQuantity != 5 {
		t.Fatalf("held %v shortfalls %+v, want nothing held and a shortfall of 5", w.held.All(), got)
	}
	if staged := w.stagedQty(t, ""); staged != 5 {
		t.Fatalf("fleet staged %d, want the return's 5", staged)
	}
}

func TestDecideHeldDisposition_AReleaseRestagesTheUnitsOwner(t *testing.T) {
	w := newStagedWorld(t)
	if _, err := w.receive.ExecuteFor(ctx, "SKU-1", "seller-a", mustQty(t, 4)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.hold.Execute(ctx, receivingHold("ce-o3", 4, "QC_PENDING")); err != nil {
		t.Fatal(err)
	}
	decide := &usecases.DecideHeldDisposition{Held: w.held, Receive: w.receive, Events: w.env.Events, Clock: w.env.Clock}
	if _, err := decide.Execute(ctx, usecases.DecideHeldDispositionCommand{HeldUnitID: w.held.All()[0].ID(), Disposition: stock.DispositionRelease}); err != nil {
		t.Fatal(err)
	}
	if got := w.stagedQty(t, "seller-a"); got != 4 {
		t.Fatalf("seller-a staged %d after the release, want 4", got)
	}
	if got := w.stagedQty(t, ""); got != 0 {
		t.Fatalf("fleet staged %d, want 0", got)
	}
}

func TestStowContainer_AFirstStowDrawsItsOwnerAndARestowDrawsNothing(t *testing.T) {
	w, ledger, metrics := stagedCW()
	w.bin(t, "S1-A-Z-1-1-1-1", "S1", 100, container.HandlingCase)
	w.bin(t, "S1-A-Z-1-1-2-1", "S1", 100, container.HandlingPallet)
	w.registered(t, "LPN-1") // books (stages) 12 seller-a
	if _, err := w.Stow.Execute(ctx, "LPN-1", "S1-A-Z-1-1-1-1"); err != nil {
		t.Fatal(err)
	}
	if got := stagedOf(t, ledger, "SKU-1", "seller-a"); got != 0 || metrics.units != 0 {
		t.Fatalf("after the first stow: seller-a staged %d overdraw %d, want 0 and 0", got, metrics.units)
	}
	stage(t, ledger, "SKU-1", "seller-a", 3)
	if _, err := w.Stow.Execute(ctx, "LPN-1", "S1-A-Z-1-1-2-1"); err != nil {
		t.Fatal(err)
	}
	if got := stagedOf(t, ledger, "SKU-1", "seller-a"); got != 3 || metrics.units != 0 {
		t.Fatalf("after the restow: seller-a staged %d overdraw %d, want 3 and 0", got, metrics.units)
	}
}

func TestFillTote_DrawsTheCommandsOwnerAndCountsTheOverdraw(t *testing.T) {
	w := newTW()
	ledger, metrics := memory.NewStagedStockRepo(), &overdrawMetrics{}
	w.Fill.Staged = &usecases.StagedDraw{Repo: ledger, Metrics: metrics}
	w.bin(t, decant, "WH1", 100, container.HandlingUnknown)
	if _, _, err := w.Register.Execute(ctx, "TOTE-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Stow.Execute(ctx, "TOTE-1", decant); err != nil {
		t.Fatal(err)
	}
	stage(t, ledger, "SKU-1", "seller-a", 4)
	stage(t, ledger, "SKU-1", "", 9)
	if _, err := w.Fill.Execute(ctx, usecases.FillToteCommand{LPN: "TOTE-1", SKU: "SKU-1", Quantity: 6, OwnerRef: "seller-a"}); err != nil {
		t.Fatal(err)
	}
	if got := stagedOf(t, ledger, "SKU-1", "seller-a"); got != 0 || metrics.units != 2 {
		t.Fatalf("seller-a staged %d overdraw %d, want 0 and 2", got, metrics.units)
	}
	if got := stagedOf(t, ledger, "SKU-1", ""); got != 9 {
		t.Fatalf("fleet staged %d, want 9 untouched", got)
	}
}
