package usecases

import (
	"context"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// ReconcileCountOverageCommand is one decision for a count overage.
type ReconcileCountOverageCommand struct {
	OverageID string
	Decision  stock.OverageDecision
	// SKU identifies the counted stock when the count recorded none; with a
	// recorded SKU it must be empty or equal. REJECT ignores it.
	SKU shared.SKU
	// Note is the free-text reason of the decision, at most
	// stock.MaxOverageNote characters.
	Note string
}

// ReconcileCountOverage settles a surplus a cycle count found (ADR 0057),
// mirroring the human approval step of held-stock disposition (ADR 0052).
// APPROVE books the surplus as a loose stock unit in the counted bin, subject
// to the same rules as a stow: the bin must exist, have a known site and room
// for the quantity, accept loose stock, and the SKU must pass the hazmat
// placement and DOT segregation checks. REJECT books nothing.
//
// The decision, every write it causes (bin occupancy, the new unit, the
// overage) and every event (CountOverageReconciled or CountOverageRejected,
// plus BinStockLevelChanged with reason COUNT on approval) commit in ONE
// UnitOfWork: a refusal or a failure leaves the overage OPEN and the bin
// untouched.
type ReconcileCountOverage struct {
	Overages  ports.CountOverageRepo
	Stock     ports.StockRepo
	Locations ports.LocationRepo
	Events    ports.EventPublisher
	Clock     ports.Clock
	// Placement supplies the stow rules an approval re-checks (hazmat zone,
	// temperature class, DOT segregation, automated storage). Optional: nil
	// applies none, like a StowStock built without classifications.
	Placement *StowStock
	// UnitOfWork brackets the approval atomically (ADR 0017). Optional.
	UnitOfWork ports.UnitOfWork
	// Levels raises BinStockLevelChanged (COUNT) for the booked unit in the
	// same transaction (ADR 0040). Optional: nil means "not emitted".
	Levels *BinLevelEmitter
}

// Execute decides cmd and returns the settled overage. It returns
// ErrCountOverageNotFound for an unknown id, stock.ErrCountOverageClosed for
// one already decided, an error wrapping stock.ErrInvalidOverageDecision for a
// decision outside the closed set, stock.ErrOverageSKURequired or
// stock.ErrOverageSKUMismatch for a SKU the approval cannot use, and for an
// approval the bin cannot take ErrBinNotFound, ErrBinSiteUnknown,
// location.ErrBinFull, ErrAutomatedStorageRequiresContainer or the hazmat
// placement errors of StowStock; none of them changes anything.
func (uc *ReconcileCountOverage) Execute(ctx context.Context, cmd ReconcileCountOverageCommand) (*stock.CountOverage, error) {
	if _, err := stock.ParseOverageDecision(string(cmd.Decision)); err != nil {
		return nil, err
	}
	var overage *stock.CountOverage
	err := uc.Levels.Atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		var err error
		overage, err = uc.Overages.FindByID(ctx, cmd.OverageID)
		if err != nil {
			return err
		}
		if overage == nil {
			return ErrCountOverageNotFound
		}
		if cmd.Decision == stock.DecisionReject {
			return uc.reject(ctx, overage, cmd.Note)
		}
		return uc.approve(ctx, overage, cmd)
	})
	if err != nil {
		return nil, err
	}
	return overage, nil
}

func (uc *ReconcileCountOverage) reject(ctx context.Context, o *stock.CountOverage, note string) error {
	now := uc.Clock.Now()
	if err := o.Reject(note, now); err != nil {
		return err
	}
	if err := uc.Overages.Save(ctx, o); err != nil {
		return err
	}
	return uc.Events.Publish(ctx, shared.NewCountOverageRejected(now, o.ID(), o.BinID(), o.SKU(), o.Quantity(), string(stock.DecisionReject)))
}

func (uc *ReconcileCountOverage) approve(ctx context.Context, o *stock.CountOverage, cmd ReconcileCountOverageCommand) error {
	sku, err := o.ResolveSKU(cmd.SKU)
	if err != nil {
		return err
	}
	bin, err := uc.destination(ctx, sku, o.BinID())
	if err != nil {
		return err
	}
	unitID, err := uc.Stock.NextID(ctx)
	if err != nil {
		return err
	}
	unit, err := stock.NewLooseUnit(unitID, sku, bin.ID(), o.Quantity(), bin.EffectiveSite(), o.OwnerRef())
	if err != nil {
		return err
	}
	if err := bin.Occupy(o.Quantity()); err != nil {
		return err
	}
	now := uc.Clock.Now()
	if err := o.Approve(sku, unitID, cmd.Note, now); err != nil {
		return err
	}
	if err := uc.Locations.Save(ctx, bin); err != nil {
		return err
	}
	if err := uc.Stock.Save(ctx, unit); err != nil {
		return err
	}
	if err := uc.Overages.Save(ctx, o); err != nil {
		return err
	}
	if err := uc.Levels.TrackFor(ctx, shared.BinLevelCount, bin.ID(), sku, o.OwnerRef()); err != nil {
		return err
	}
	return uc.Events.Publish(ctx, shared.NewCountOverageReconciled(now, o.ID(), o.BinID(), sku, o.Quantity(), string(stock.DecisionApprove), unitID))
}

// destination loads the bin of the count and checks it can take sku as loose
// stock: it exists, its site is known, it holds loose stock, and the SKU's
// hazmat placement and DOT segregation rules pass (the checks of StowStock).
func (uc *ReconcileCountOverage) destination(ctx context.Context, sku shared.SKU, binID shared.BinId) (*location.Bin, error) {
	bin, err := uc.Locations.FindByID(ctx, binID)
	if err != nil {
		return nil, err
	}
	if bin == nil {
		return nil, ErrBinNotFound
	}
	if bin.EffectiveSite() == "" {
		return nil, ErrBinSiteUnknown
	}
	if uc.Placement == nil {
		return bin, nil
	}
	if err := refuseLooseInto(ctx, uc.Placement.LocationTypes, binID); err != nil {
		return nil, err
	}
	if err := uc.Placement.checkPlacement(ctx, sku, binID); err != nil {
		return nil, err
	}
	if err := uc.Placement.checkSegregation(ctx, sku, binID); err != nil {
		return nil, err
	}
	return bin, nil
}
