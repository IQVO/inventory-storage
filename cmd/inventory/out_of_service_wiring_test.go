package main

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/system"
)

// Every REST write that puts stock into a bin gets the same out-of-service
// lookup (ADR 0060): the loose stow, the placement shared by container
// stows, case breaks and totes, the transfer stow and the relocation.
func TestBuildServer_WiresTheServiceLookupIntoEveryStowIntoABin(t *testing.T) {
	services := memory.NewBinServices()
	s := buildServer(memoryAdapters(quietLogger()), system.Clock{}, nil, noHandlingUnits{}, noLocationTypes{}, services, nil, nil)
	if s.StowStock.Services != services || s.StowTransferStock.Services != services || s.RelocateStock.Services != services {
		t.Fatal("StowStock, StowTransferStock and RelocateStock must refuse an out-of-service bin")
	}
	if s.StowContainer.Placement.Services != services || s.BreakCase.Placement.Services != services ||
		s.FillTote.Placement.Services != services || s.StowTote.Placement.Services != services {
		t.Fatal("the shared placement must refuse an out-of-service bin")
	}
}

// A completed RELOCATE or REPLENISH task (both build newRelocateStock) books a
// move the floor already made:
// refusing it would leave the ledger without stock that is physically in the
// bin, so the task-completion wiring applies no out-of-service rule.
func TestTaskCompletionRelocationsBookAMoveIntoAnOutOfServiceBin(t *testing.T) {
	rs := newRelocateStock(memoryAdapters(quietLogger()), system.Clock{}, noLocationTypes{})
	if rs.Services != nil {
		t.Fatal("the task-completion RelocateStock must not refuse an out-of-service bin")
	}
}
