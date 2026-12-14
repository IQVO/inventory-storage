package usecases_test

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/container"
	"github.com/claudioed/inventory-storage/internal/domain/relocation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/transfer"
)

const (
	outBin = "WH1-STOR-RSV-A05-01-01-A"
	inBin  = "WH1-STOR-RSV-A06-01-01-A"
)

// serviceBins registers one bin facility-layout has taken out of service and
// one that is in service, both taking eaches and cases.
func (w *tw) serviceBins(t *testing.T) *memory.BinServices {
	t.Helper()
	w.bin(t, outBin, "WH1", 1000, container.HandlingCase)
	w.bin(t, inBin, "WH1", 1000, container.HandlingCase)
	services := memory.NewBinServices()
	services.SetOutOfService(outBin, true)
	return services
}

func TestStowIntoAnOutOfServiceBinIsRefused(t *testing.T) {
	w := newTW()
	services := w.serviceBins(t)
	stow := &usecases.StowStock{Stock: w.Stock, Locations: w.Locations, Events: w.Events, Clock: w.Clock, Services: services}
	if _, err := stow.Execute(context.Background(), "SKU-1", 5, outBin); !errors.Is(err, usecases.ErrLocationOutOfService) {
		t.Fatalf("err = %v, want ErrLocationOutOfService", err)
	}
	units, _ := w.Stock.FindBySKU(context.Background(), "SKU-1")
	if w.occupied(t, outBin) != 0 || len(units) != 0 || len(w.Events.Events()) != 0 {
		t.Fatal("a refused stow wrote something")
	}
	if _, err := stow.Execute(context.Background(), "SKU-1", 5, inBin); err != nil {
		t.Fatalf("an in-service bin must still take stock: %v", err)
	}
}

func TestStowIsAllowedAgainOnceTheBinReturnsToService(t *testing.T) {
	w := newTW()
	services := w.serviceBins(t)
	stow := &usecases.StowStock{Stock: w.Stock, Locations: w.Locations, Events: w.Events, Clock: w.Clock, Services: services}
	services.SetOutOfService(outBin, false)
	if _, err := stow.Execute(context.Background(), "SKU-1", 5, outBin); err != nil {
		t.Fatalf("a returned bin must take stock: %v", err)
	}
	unguarded := &usecases.StowStock{Stock: w.Stock, Locations: w.Locations, Events: w.Events, Clock: w.Clock}
	services.SetOutOfService(outBin, true)
	if _, err := unguarded.Execute(context.Background(), "SKU-1", 5, outBin); err != nil {
		t.Fatalf("a StowStock without Services keeps today's behaviour: %v", err)
	}
}

// failingServices is a service lookup whose read fails.
type failingServices struct{ err error }

func (f failingServices) OutOfService(context.Context, shared.BinId) (bool, error) {
	return false, f.err
}

func TestServiceLookupErrorPropagatesFromTheGuard(t *testing.T) {
	w := newTW()
	w.serviceBins(t)
	boom := errors.New("x")
	stow := &usecases.StowStock{Stock: w.Stock, Locations: w.Locations, Events: w.Events, Clock: w.Clock, Services: failingServices{err: boom}}
	if _, err := stow.Execute(context.Background(), "SKU-1", 5, inBin); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the lookup's error", err)
	}
	if w.occupied(t, inBin) != 0 || len(w.Events.Events()) != 0 {
		t.Fatal("a stow whose service lookup failed wrote something")
	}
}

func TestContainerStowIntoAnOutOfServiceBinIsRefused(t *testing.T) {
	w := newTW()
	services := w.serviceBins(t)
	w.Stow.Placement = &usecases.StowStock{Stock: w.Stock, Services: services}
	w.cw.Stow.Placement = w.Stow.Placement
	w.registered(t, "003400000000000017")
	if _, err := w.cw.Stow.Execute(context.Background(), "003400000000000017", outBin); !errors.Is(err, usecases.ErrLocationOutOfService) {
		t.Fatalf("err = %v, want ErrLocationOutOfService", err)
	}
	if _, err := w.cw.Stow.Execute(context.Background(), "003400000000000017", inBin); err != nil {
		t.Fatalf("an in-service bin must take the case: %v", err)
	}
	w.Break.Placement = w.Stow.Placement
	looseOut := shared.BinId("WH1-STOR-RSV-A07-01-01-A")
	w.bin(t, looseOut.String(), "WH1", 1000, container.HandlingEach)
	services.SetOutOfService(looseOut, true)
	if _, err := w.Break.Execute(context.Background(), "003400000000000017", looseOut); !errors.Is(err, usecases.ErrLocationOutOfService) {
		t.Fatalf("break into an out-of-service bin: err = %v", err)
	}
}

func TestRelocationIntoAnOutOfServiceBinIsRefused(t *testing.T) {
	w := newTW()
	services := w.serviceBins(t)
	stow := &usecases.StowStock{Stock: w.Stock, Locations: w.Locations, Events: w.Events, Clock: w.Clock}
	if _, err := stow.Execute(context.Background(), "SKU-1", 5, inBin); err != nil {
		t.Fatal(err)
	}
	if _, err := stow.Execute(context.Background(), "SKU-1", 5, outBin); err != nil {
		t.Fatal(err)
	}
	move := &usecases.RelocateStock{Stock: w.Stock, Locations: w.Locations, Relocations: memoryRelocations(), Events: w.Events, Clock: w.Clock, Services: services}
	_, err := move.Execute(context.Background(), usecases.RelocateStockCommand{SKU: "SKU-1", FromBin: inBin, ToBin: outBin, Quantity: 2, Reason: relocation.ReasonManual})
	if !errors.Is(err, usecases.ErrLocationOutOfService) {
		t.Fatalf("err = %v, want ErrLocationOutOfService", err)
	}
	// Stock already in the out-of-service bin can still be moved out of it.
	if _, err := move.Execute(context.Background(), usecases.RelocateStockCommand{SKU: "SKU-1", FromBin: outBin, ToBin: inBin, Quantity: 2, Reason: relocation.ReasonManual}); err != nil {
		t.Fatalf("a move out of an out-of-service bin must succeed: %v", err)
	}
}

func TestTransferStowIntoAnOutOfServiceBinIsRefused(t *testing.T) {
	e := newReceiptEnv()
	services := memory.NewBinServices()
	services.SetOutOfService(outBin, true)
	seedAllocatedLine(t, e, "tr-1", "tl-1", "SITE-ORIG", "SKU-T", 5)
	seedDestBin(t, e, outBin, "WH1", 100)
	if _, err := e.stageUseCase().Execute(context.Background(), receiptCmd("tr-1", "tl-1", "WH1", "SKU-T", 5)); err != nil {
		t.Fatalf("stage: %v", err)
	}
	before := len(e.Events.Events())
	uc := e.stowUseCase()
	uc.Services = services
	_, err := uc.Execute(context.Background(), "tl-1", []usecases.StowBin{{BinID: outBin, Quantity: 5}})
	if !errors.Is(err, usecases.ErrLocationOutOfService) {
		t.Fatalf("err = %v, want ErrLocationOutOfService", err)
	}
	r, _ := e.Receipts.FindByTransferLineID(context.Background(), "tl-1")
	units, _ := e.Stock.FindBySKU(context.Background(), "SKU-T")
	if r == nil || r.State() != transfer.ReceiptStaged || len(units) != 0 || len(e.Events.Events()) != before {
		t.Fatalf("a refused transfer stow wrote something: receipt %+v, units %d, events %d -> %d", r, len(units), before, len(e.Events.Events()))
	}
}

func TestStockInAnOutOfServiceBinStaysReservable(t *testing.T) {
	w := newTW()
	w.serviceBins(t)
	// The stock was stowed before the bin went out of service; it is still
	// physically there, so it stays usable (ADR 0060).
	stow := &usecases.StowStock{Stock: w.Stock, Locations: w.Locations, Events: w.Events, Clock: w.Clock}
	if _, err := stow.Execute(context.Background(), "SKU-1", 5, outBin); err != nil {
		t.Fatal(err)
	}
	usable, err := (&usecases.GetUsable{Stock: w.Stock}).Execute(context.Background(), "SKU-1")
	if err != nil || usable.Usable != 5 {
		t.Fatalf("usable = %+v %v, want 5: stock in an out-of-service bin is still there", usable, err)
	}
}

// An empty tote carries no unit, so a placement check that runs per unit
// never runs: the tote must still be refused by an out-of-service bin, and
// keep its location. The same tote is stowed into an in-service bin.
func TestEmptyToteStowIntoAnOutOfServiceBinIsRefused(t *testing.T) {
	w := newTW()
	services := w.serviceBins(t)
	w.Stow.Placement = &usecases.StowStock{Stock: w.Stock, Services: services}
	w.bin(t, decant, "WH1", 100, container.HandlingUnknown)
	if _, _, err := w.Register.Execute(context.Background(), "TOTE-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Stow.Execute(context.Background(), "TOTE-1", decant); err != nil {
		t.Fatalf("place at decant: %v", err)
	}
	before := len(w.Events.Events())
	if _, err := w.Stow.Execute(context.Background(), "TOTE-1", outBin); !errors.Is(err, usecases.ErrLocationOutOfService) {
		t.Fatalf("err = %v, want ErrLocationOutOfService", err)
	}
	tote, err := w.Totes.FindByLPN(context.Background(), "TOTE-1")
	if err != nil || tote == nil || tote.BinID() != decant {
		t.Fatalf("a refused stow moved the tote: %+v %v", tote, err)
	}
	if len(w.Events.Events()) != before {
		t.Fatal("a refused stow published an event")
	}
	if _, err := w.Stow.Execute(context.Background(), "TOTE-1", inBin); err != nil {
		t.Fatalf("an in-service bin must take the empty tote: %v", err)
	}
}

// A tote never placed anywhere (just registered) is refused too.
func TestUnplacedEmptyToteStowIntoAnOutOfServiceBinIsRefused(t *testing.T) {
	w := newTW()
	services := w.serviceBins(t)
	w.Stow.Placement = &usecases.StowStock{Stock: w.Stock, Services: services}
	if _, _, err := w.Register.Execute(context.Background(), "TOTE-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Stow.Execute(context.Background(), "TOTE-1", outBin); !errors.Is(err, usecases.ErrLocationOutOfService) {
		t.Fatalf("err = %v, want ErrLocationOutOfService", err)
	}
	tote, _ := w.Totes.FindByLPN(context.Background(), "TOTE-1")
	if tote == nil || tote.IsPlaced() {
		t.Fatalf("a refused stow placed the tote: %+v", tote)
	}
}
