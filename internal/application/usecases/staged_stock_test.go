package usecases_test

import (
	"context"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// The staged stock ledger (ADR 0058): a receipt stages, a stow draws, a
// receiving hold moves what is still staged and reports the rest.

type overdrawMetrics struct{ units int }

func (m *overdrawMetrics) StowOverdraw(_ context.Context, units int) { m.units += units }

type stagedWorld struct {
	*receivingHoldWorld
	staged   *memory.StagedStockRepo
	receive  *usecases.ReceiveStock
	stow     *usecases.StowStock
	overdraw *overdrawMetrics
}

func newStagedWorld(t *testing.T) *stagedWorld {
	t.Helper()
	w := &stagedWorld{receivingHoldWorld: newReceivingHoldWorld(), staged: memory.NewStagedStockRepo(), overdraw: &overdrawMetrics{}}
	e := w.env
	w.hold.Staged, w.hold.Events, w.hold.Clock = w.staged, e.Events, e.Clock
	w.receive = &usecases.ReceiveStock{Events: e.Events, Clock: e.Clock, Staged: w.staged}
	w.stow = &usecases.StowStock{Stock: e.Stock, Locations: e.Locations, Events: e.Events, Clock: e.Clock,
		Staged: &usecases.StagedDraw{Repo: w.staged, Metrics: w.overdraw}}
	seedBin(t, e, mustBinID(t, "A-1-1"), 100)
	return w
}

func (w *stagedWorld) stagedQty(t *testing.T, owner shared.OwnerRef) int {
	t.Helper()
	row, err := w.staged.Lock(context.Background(), "SKU-1", owner)
	if err != nil {
		t.Fatal(err)
	}
	return row.Quantity()
}

func (w *stagedWorld) shortfalls() []shared.StagedHoldShortfall {
	var out []shared.StagedHoldShortfall
	for _, ev := range w.env.Events.Events() {
		if s, ok := ev.(shared.StagedHoldShortfall); ok {
			out = append(out, s)
		}
	}
	return out
}

func TestReceiveStock_StagesTheOwnersUnits(t *testing.T) {
	w := newStagedWorld(t)
	ctx := context.Background()
	if _, err := w.receive.ExecuteFor(ctx, "SKU-1", "seller-a", mustQty(t, 5)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.receive.Execute(ctx, "SKU-1", mustQty(t, 2)); err != nil {
		t.Fatal(err)
	}
	if got := w.stagedQty(t, "seller-a"); got != 5 {
		t.Fatalf("seller-a staged %d, want 5", got)
	}
	if got := w.stagedQty(t, ""); got != 2 {
		t.Fatalf("fleet staged %d, want 2", got)
	}
}

func TestStowStock_DrawsTheStagedUnitsAndCountsTheOverdraw(t *testing.T) {
	w := newStagedWorld(t)
	ctx := context.Background()
	if _, err := w.receive.Execute(ctx, "SKU-1", mustQty(t, 4)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.stow.Execute(ctx, "SKU-1", mustQty(t, 3), mustBinID(t, "A-1-1")); err != nil {
		t.Fatal(err)
	}
	if got := w.stagedQty(t, ""); got != 1 || w.overdraw.units != 0 {
		t.Fatalf("staged %d overdraw %d, want 1 and 0", got, w.overdraw.units)
	}
	// Lenient: a stow beyond what is staged still succeeds, floored at zero.
	if _, err := w.stow.Execute(ctx, "SKU-1", mustQty(t, 5), mustBinID(t, "A-1-1")); err != nil {
		t.Fatalf("an overdrawn stow was refused: %v", err)
	}
	if got := w.stagedQty(t, ""); got != 0 || w.overdraw.units != 4 {
		t.Fatalf("staged %d overdraw %d, want 0 and 4", got, w.overdraw.units)
	}
}

func TestHoldInboundReceiptLine_MovesAFullyStagedLine(t *testing.T) {
	w := newStagedWorld(t)
	ctx := context.Background()
	if _, err := w.receive.ExecuteFor(ctx, "SKU-1", "seller-a", mustQty(t, 5)); err != nil {
		t.Fatal(err)
	}
	if out, err := w.hold.Execute(ctx, receivingHold("ce-s1", 5, "QC_PENDING")); err != nil || out != usecases.LineHeld {
		t.Fatalf("outcome %s err %v", out, err)
	}
	units := w.held.All()
	if len(units) != 1 || units[0].Quantity().Int() != 5 {
		t.Fatalf("held units %v", units)
	}
	if got := w.stagedQty(t, "seller-a"); got != 0 {
		t.Fatalf("staged left %d, want 0", got)
	}
	if len(w.shortfalls()) != 0 || w.metrics.units["QC_PENDING"] != 5 {
		t.Fatalf("shortfalls %v gauge %v", w.shortfalls(), w.metrics.units)
	}
}

func TestHoldInboundReceiptLine_AfterAPartWasStowedHoldsTheRestAndReportsTheShortfall(t *testing.T) {
	w := newStagedWorld(t)
	ctx := context.Background()
	if _, err := w.receive.ExecuteFor(ctx, "SKU-1", "seller-a", mustQty(t, 2)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.hold.Execute(ctx, receivingHold("ce-s2", 5, "SUSPECT")); err != nil {
		t.Fatal(err)
	}
	units := w.held.All()
	if len(units) != 1 || units[0].Quantity().Int() != 2 {
		t.Fatalf("held units %v, want one of 2", units)
	}
	got := w.shortfalls()
	want := shared.NewStagedHoldShortfall(w.env.Clock.Now(), "SKU-1", "seller-a", "SUSPECT", "rcpt-1", "ASN-1001", 1, 5, 2, 3, units[0].ID())
	if len(got) != 1 || got[0] != want {
		t.Fatalf("shortfalls %+v, want %+v", got, want)
	}
	if w.metrics.units["SUSPECT"] != 2 {
		t.Fatalf("held gauge %v, want SUSPECT:2", w.metrics.units)
	}
}

func TestHoldInboundReceiptLine_WithNothingStagedHoldsNothing(t *testing.T) {
	w := newStagedWorld(t)
	if out, err := w.hold.Execute(context.Background(), receivingHold("ce-s3", 4, "QC_PENDING")); err != nil || out != usecases.LineHeld {
		t.Fatalf("outcome %s err %v", out, err)
	}
	if n := len(w.held.All()); n != 0 {
		t.Fatalf("held units %d, want 0", n)
	}
	got := w.shortfalls()
	if len(got) != 1 || got[0].MovedQuantity != 0 || got[0].ShortfallQuantity != 4 || got[0].HeldUnitID != "" {
		t.Fatalf("shortfalls %+v", got)
	}
	if n := w.eventsNamed("StockHeld"); n != 0 || len(w.metrics.units) != 0 {
		t.Fatalf("StockHeld %d gauge %v", n, w.metrics.units)
	}
}
