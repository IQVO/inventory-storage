package main_test

// Step definitions for features/out_of_service.feature (ADR 0060): a bin
// facility-layout has taken out of service takes no new stock through any
// REST write, and takes it again once it returns. Every action and assertion
// goes through REST; the out-of-service state is the facility cache's copy in
// production and a memory.BinServices here.

import (
	"context"
	"net/http"

	"github.com/cucumber/godog"

	inboundhttp "github.com/claudioed/inventory-storage/internal/adapters/inbound/http"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// wireOutOfService gives every REST write that puts stock into a bin the same
// out-of-service lookup, as cmd/inventory does: the loose stow, the shared
// placement of container stows, case breaks and totes, the transfer stow and
// the relocation.
func (w *world) wireOutOfService(s *inboundhttp.Server) {
	services := memory.NewBinServices()
	s.StowStock.Services = services
	s.StowTransferStock.Services = services
	s.RelocateStock.Services = services
	if s.FillTote.Placement != nil {
		s.FillTote.Placement.Services = services
	}
	if s.StowTote.Placement != nil {
		s.StowTote.Placement.Services = services
	}
	if s.StowContainer.Placement != nil {
		s.StowContainer.Placement.Services = services
	}
	if s.BreakCase.Placement != nil {
		s.BreakCase.Placement.Services = services
	}
	w.services = services
}

func (w *world) binIsOutOfService(_ context.Context, bin string) error {
	w.services.SetOutOfService(shared.BinId(bin), true)
	return nil
}

func (w *world) binReturnsToService(_ context.Context, bin string) error {
	w.services.SetOutOfService(shared.BinId(bin), false)
	return nil
}

func (w *world) stockIsRelocated(ctx context.Context, qty int, sku, from, to string) error {
	return w.record(ctx, http.MethodPost, "/relocations", map[string]any{
		"siteCode": "WH1", "sku": sku, "fromBin": from, "toBin": to, "quantity": qty, "reason": "MANUAL",
	})
}

func (w *world) registerOutOfServiceSteps(sc *godog.ScenarioContext) {
	sc.Step(`^facility-layout takes bin "([^"]*)" out of service$`, w.binIsOutOfService)
	sc.Step(`^facility-layout returns bin "([^"]*)" to service$`, w.binReturnsToService)
	sc.Step(`^(\d+) of "([^"]*)" are relocated from "([^"]*)" to "([^"]*)"$`, w.stockIsRelocated)
}
