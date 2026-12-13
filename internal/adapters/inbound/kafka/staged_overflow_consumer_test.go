package kafka

import (
	"context"
	"math"
	"sync"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// nearlyFullLedger is a staged ledger whose fleet row of SKU-1 is one unit
// below overflow, so any receipt of SKU-1 trips stock.ErrStagedQuantityOverflow.
func nearlyFullLedger(t *testing.T) *memory.StagedStockRepo {
	t.Helper()
	repo := memory.NewStagedStockRepo()
	row, err := stock.RehydrateStagedStock("SKU-1", "", math.MaxInt64-1)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(context.Background(), row); err != nil {
		t.Fatal(err)
	}
	return repo
}

type overflowCount struct {
	mu    sync.Mutex
	units map[string]int
}

func (m *overflowCount) InboundReceiptUnits(_ context.Context, outcome string, units int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.units == nil {
		m.units = map[string]int{}
	}
	m.units[outcome] += units
}

// A line the staged ledger refuses is deterministic: retrying it can never
// succeed, so it is malformed. It is logged, counted and committed past, and
// the line after it is still booked (reviewer F1b: never a poison message).
func TestInboundReceiptConsumer_ALineThatOverflowsTheStagedTotalIsCommittedPast(t *testing.T) {
	f := newReceiptFixture(0,
		receiptMsg(0, receiptCE(t, "ce-big", typeReceiptLineReceived, lineData("SKU-1", 5, "Good"))),
		receiptMsg(1, receiptCE(t, "ce-ok", typeReceiptLineReceived, lineData("SKU-9", 7, "Good"))),
	)
	book := f.consumer.Book.(*usecases.BookInboundReceiptLine)
	book.Receive.(*usecases.ReceiveStock).Staged = nearlyFullLedger(t)
	metrics := &overflowCount{}
	book.Metrics = metrics

	f.runUntilCommitted(t, 2)

	if n := f.stock.attemptCount(); n != 1 {
		t.Fatalf("StockReceived publishes = %d, want 1 (the overflowing line is never retried)", n)
	}
	if got := metrics.units[ports.InboundReceiptOutcomeStagedOverflow]; got != 5 {
		t.Fatalf("staged_overflow units = %d, want 5 (%v)", got, metrics.units)
	}
}

func TestReturnLineConsumer_ALineThatOverflowsTheStagedTotalIsCommittedPast(t *testing.T) {
	f := newReturnFixture(0,
		returnMsg(0, returnCE(t, "ce-big", typeReturnLineStaged, stagedLineData("SKU-1", 2, "Good"))),
		returnMsg(1, returnCE(t, "ce-ok", typeReturnLineStaged, stagedLineData("SKU-9", 2, "Good"))),
	)
	f.consumer.Book.(*usecases.BookReturnLine).Receive.(*usecases.ReceiveStock).Staged = nearlyFullLedger(t)

	f.runUntilCommitted(t, 2)

	if n := f.stock.attemptCount(); n != 1 {
		t.Fatalf("StockReceived publishes = %d, want 1 (the overflowing line is never retried)", n)
	}
}
