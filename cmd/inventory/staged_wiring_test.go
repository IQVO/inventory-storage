package main

import (
	"context"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/system"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

type recordingOverdraw struct{ units int }

func (r *recordingOverdraw) StowOverdraw(_ context.Context, units int) { r.units += units }

func stagedAdapters() adapterSet {
	set := memoryAdapters(quietLogger())
	set.staged = memory.NewStagedStockRepo()
	set.stagedMetrics = &recordingOverdraw{}
	return set
}

// The staged stock ledger (ADR 0058) is optional on every use case (nil = no
// ledger), so a field dropped from the composition root would silently bring
// back the double count: a hold booked on top of units that stay stowable.
// Every receipt, every stow of received goods and the receiving hold must use
// the adapter set's one ledger.
func TestBuildServer_WiresTheStagedLedgerIntoTheReceiptAndEveryReceivedStow(t *testing.T) {
	set := stagedAdapters()
	s := buildServer(set, system.Clock{}, nil, noHandlingUnits{}, noLocationTypes{}, noServices{}, nil, nil)
	if s.ReceiveStock.Staged != set.staged {
		t.Fatal("POST /stock-receipts must stage into the ledger")
	}
	for name, d := range map[string]*usecases.StagedDraw{
		"StowStock": s.StowStock.Staged, "StowContainer": s.StowContainer.Staged, "FillTote": s.FillTote.Staged,
	} {
		if d == nil || d.Repo != set.staged || d.Metrics != set.stagedMetrics {
			t.Fatalf("%s must draw from the ledger and count the overdraw: %+v", name, d)
		}
	}
	release, ok := s.DecideHeldDisposition.Receive.(*usecases.ReceiveStock)
	if !ok || release.Staged != set.staged {
		t.Fatal("a RELEASE disposition must stage the released units")
	}
}

func TestAdapterSet_TheReceivingHoldAndTheReceiptsUseTheLedger(t *testing.T) {
	set := stagedAdapters()
	clock := system.Clock{}
	hold := set.holdInboundReceiptLine(clock, memory.NewProcessedEventRepo())
	if hold.Staged != set.staged || hold.Events != set.publisher || hold.Clock == nil || hold.Hold == nil {
		t.Fatalf("the receiving hold must move staged units and publish the shortfall: %+v", hold)
	}
	if set.receiveStock(clock).Staged != set.staged {
		t.Fatal("the inbound and return-line receipts must stage into the ledger")
	}
}
