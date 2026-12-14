package main

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/system"
)

// The demand guard is optional on ReserveStock (nil = not serialised), so a
// field dropped from the composition root would silently bring back two
// reservations for two identical requests at the same moment (ADR 0059).
// POST /reservations and the full-case reservation share the one guard.
func TestBuildServer_WiresTheDemandGuardIntoEveryReservation(t *testing.T) {
	set := memoryAdapters(quietLogger())
	s := buildServer(set, system.Clock{}, nil, noHandlingUnits{}, noLocationTypes{}, noServices{}, nil, nil)
	if s.ReserveStock.Guard == nil || s.ReserveStock.Guard != set.demandGuard {
		t.Fatal("POST /reservations must lock the demand")
	}
	if s.ReserveFullCases.Reserve.Guard != set.demandGuard {
		t.Fatal("the full-case reservation must lock the demand")
	}
}

func TestBuildAdapters_UsesTheTransactionScopedPostgresDemandGuard(t *testing.T) {
	if _, ok := postgresRepos(nil).demandGuard.(postgres.DemandGuard); !ok {
		t.Fatal("the runtime adapter set must lock demands with the Postgres transaction lock")
	}
}
