package main

import (
	inboundhttp "github.com/claudioed/inventory-storage/internal/adapters/inbound/http"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// buildServer wires the repositories, event publisher, location lookup,
// clock and reservation metrics into use cases and returns the inbound
// HTTP server's dependency struct.
func buildServer(
	a adapterSet,
	clock ports.Clock,
	locationLookup ports.LocationClassificationLookup,
	handlingUnits ports.BinHandlingUnitLookup,
	locationTypes ports.BinLocationTypeLookup,
	services ports.BinServiceLookup,
	reservationMetrics ports.ReservationMetrics,
	readiness *inboundhttp.Readiness,
) *inboundhttp.Server {
	stockRepo, locationRepo, reservationRepo, classificationRepo := a.stock, a.locations, a.reservations, a.classifications
	publisher, uow := a.publisher, a.uow
	levels := a.levelEmitter(clock)
	reserve := &usecases.ReserveStock{Stock: stockRepo, Reservations: reservationRepo, Events: publisher, Clock: clock, Metrics: reservationMetrics, UnitOfWork: uow, Levels: levels, Forward: postgres.NewForwardFaceRepo(a.pool), Guard: a.demandGuard}
	// placement applies the hazmat, temperature and segregation rules of a
	// plain stow to container stows and case breaks.
	placement := &usecases.StowStock{Stock: stockRepo, Classifications: classificationRepo, LocationLookup: locationLookup, Services: services}
	return &inboundhttp.Server{
		ReceiveStock: a.receiveStock(clock),
		StowStock: &usecases.StowStock{
			Stock: stockRepo, Locations: locationRepo, Events: publisher, Clock: clock,
			Classifications: classificationRepo, LocationLookup: locationLookup, UnitOfWork: uow, Levels: levels,
			LocationTypes: locationTypes, Services: services, Staged: a.stagedDraw(),
		},
		ReserveStock:               reserve,
		RevokeReservation:          &usecases.RevokeReservation{Stock: stockRepo, Reservations: reservationRepo, Events: publisher, Clock: clock, Metrics: reservationMetrics, UnitOfWork: uow, Levels: levels},
		ConfirmPick:                &usecases.ConfirmPick{Stock: stockRepo, Locations: locationRepo, Reservations: reservationRepo, Events: publisher, Clock: clock, UnitOfWork: uow, Levels: levels, Containers: a.containers},
		GetUsable:                  &usecases.GetUsable{Stock: stockRepo},
		GetReservationsByDemandRef: &usecases.GetReservationsByDemandRef{Stock: stockRepo, Reservations: reservationRepo, Events: publisher, Clock: clock, UnitOfWork: uow, Levels: levels},
		RunCycleCount:              &usecases.RunCycleCount{Stock: stockRepo, Events: publisher, Clock: clock, UnitOfWork: uow, Levels: levels, Containers: a.containers, Overages: a.overages, Allocations: a.allocations, ExactShortfall: a.exactShortfall, Tasks: a.countProgramme(clock)}, CountTasks: a.countProgramme(clock),
		StowContainer: &usecases.StowContainer{
			Containers: a.containers, Stock: stockRepo, Locations: locationRepo, HandlingUnits: handlingUnits,
			Events: publisher, Clock: clock, Placement: placement, UnitOfWork: uow, Levels: levels, Staged: a.stagedDraw(), LotDates: a.unusableLotDates,
		},
		BreakCase: &usecases.BreakCase{
			Containers: a.containers, Stock: stockRepo, Locations: locationRepo, HandlingUnits: handlingUnits,
			Events: publisher, Clock: clock, Placement: placement, UnitOfWork: uow, Levels: levels,
			LocationTypes: locationTypes, LotDates: a.unusableLotDates,
		},
		GetContainer:      &usecases.GetContainer{Containers: a.containers},
		ListBinContainers: &usecases.ListBinContainers{Containers: a.containers, Locations: locationRepo},
		ReserveFullCases:  &usecases.ReserveFullCases{Reserve: reserve, Containers: a.containers},
		RegisterTote:      &usecases.RegisterTote{Totes: a.totes, Containers: a.containers, Events: publisher, Clock: clock, UnitOfWork: uow},
		GetTote:           &usecases.GetTote{Totes: a.totes, Stock: a.containerStock},
		FillTote: &usecases.FillTote{Totes: a.totes, Stock: stockRepo, Locations: locationRepo, Events: publisher, Clock: clock,
			Placement: placement, UnitOfWork: uow, Levels: levels, Staged: a.stagedDraw()},
		StowTote: &usecases.StowTote{Totes: a.totes, Contents: a.containerStock, Stock: stockRepo, Locations: locationRepo, Events: publisher,
			Clock: clock, Placement: placement, UnitOfWork: uow, Levels: levels},
		ListBinTotes: &usecases.ListBinTotes{Totes: a.totes, Locations: locationRepo},
		RegisterBin:  &usecases.RegisterBin{Locations: locationRepo, UnitOfWork: uow},
		GetBin:       &usecases.GetBin{Locations: locationRepo},
		StageTransferReceipt: &usecases.StageTransferReceipt{
			Transfers:  a.transfers,
			Receipts:   a.transferReceipts,
			Exceptions: a.inventoryExceptions,
			Events:     publisher,
			Clock:      clock,
			UnitOfWork: uow,
		},
		StowTransferStock: &usecases.StowTransferStock{
			Receipts:   a.transferReceipts,
			Stock:      stockRepo,
			Locations:  locationRepo,
			Events:     publisher,
			Clock:      clock,
			UnitOfWork: uow,
			Levels:     levels,
			// LocationTypes keeps loose stock out of an AutomatedStorage bin.
			LocationTypes: locationTypes,
			// Services refuses an out-of-service bin (ADR 0060).
			Services: services,
		},
		RelocateStock: restRelocateStock(a, clock, locationTypes, services),
		GetRelocation: &usecases.GetRelocation{Relocations: a.relocations},
		// Held stock (ADR 0052): the list read and the disposition decision.
		ListHeldStock:         &usecases.ListHeldStock{Held: a.held, Clock: clock},
		DecideHeldDisposition: a.decideHeldDisposition(clock),
		// Count overages (ADR 0057): the list read and the decision, which
		// books an approved surplus under the same placement rules as a stow.
		ListCountOverages: &usecases.ListCountOverages{Overages: a.overages},
		ReconcileCountOverage: &usecases.ReconcileCountOverage{
			Overages: a.overages, Stock: stockRepo, Locations: locationRepo, Events: publisher, Clock: clock, UnitOfWork: uow, Levels: levels,
			Placement: &usecases.StowStock{Stock: stockRepo, Classifications: classificationRepo, LocationLookup: locationLookup, LocationTypes: locationTypes},
		},
		Classifications: classificationRepo,
		// IdempotencyPool wires RequireIdempotencyKey onto every POST
		// route (see inboundhttp.NewRouter). nil (in-memory/no-DATABASE_URL
		// configuration) leaves those routes unprotected, mirroring
		// every other optional Postgres-backed capability here.
		IdempotencyPool: a.pool,
		// Readiness backs GET /readyz (ADR-0020 §graceful shutdown):
		// flipped to not-ready as the FIRST step of shutdown (see
		// shutdown.go), before anything else stops.
		Readiness: readiness,
	}
}

// newRelocateStock wires the intra-site relocation use case (ADR 0039),
// shared by POST /relocations and the TaskCompleted RELOCATE branch.
// locationTypes refuses a move of loose stock into an AutomatedStorage bin
// (ADR 0054); from a TaskCompleted RELOCATE it dead-letters.
func newRelocateStock(a adapterSet, clock ports.Clock, locationTypes ports.BinLocationTypeLookup) *usecases.RelocateStock {
	return &usecases.RelocateStock{
		Stock: a.stock, Locations: a.locations, Relocations: a.relocations,
		Events: a.publisher, Clock: clock, UnitOfWork: a.uow, Levels: a.levelEmitter(clock),
		LocationTypes: locationTypes,
	}
}

// restRelocateStock is POST /relocations' RelocateStock: the shared one plus
// the out-of-service refusal of the destination (ADR 0060). The TaskCompleted
// branches keep newRelocateStock without it, because they book a move the
// floor already made.
func restRelocateStock(a adapterSet, clock ports.Clock, locationTypes ports.BinLocationTypeLookup, services ports.BinServiceLookup) *usecases.RelocateStock {
	rs := newRelocateStock(a, clock, locationTypes)
	rs.Services = services
	return rs
}
