package usecases

import (
	"context"
	"math"
	"sort"
	"time"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// CycleCountResult reports whether a cycle count reconciled cleanly.
type CycleCountResult struct {
	BinID       shared.BinId
	CountedQty  shared.Quantity
	SystemQty   shared.Quantity
	Discrepancy bool
	// CountID links the overages this count recorded (ADR 0057); empty when it
	// recorded none.
	CountID string
	// Overages are the OPEN CountOverages an overage count recorded, one per
	// SKU of its breakdown, or one naming no SKU without a breakdown.
	Overages []*stock.CountOverage
}

// RunCycleCount verifies a bin's contents against system records and
// reconciles discrepancies. A shortfall (counted < system) flags the
// difference Unlocated: the physical item is lost, not present, and no
// longer known to be at that bin. An overage (counted > system) is recorded as
// an OPEN CountOverage awaiting a human decision (ADR 0057); it books no stock
// itself.
type RunCycleCount struct {
	Stock  ports.StockRepo
	Events ports.EventPublisher
	Clock  ports.Clock
	// UnitOfWork brackets every Save/Publish this use case makes
	// atomically (ADR 0017). Optional: nil means "no transactional backing".
	UnitOfWork ports.UnitOfWork
	// Levels raises BinStockLevelChanged (COUNT) for every (bin, sku) whose
	// units the shortfall marked unlocated, in the count's transaction (ADR
	// 0040). Optional: nil means "not emitted".
	Levels *BinLevelEmitter
	// Containers empties the container of a sealed-case unit the shortfall
	// marked unlocated (ADR 0045). Optional: nil leaves containers untouched.
	Containers ports.ContainerRepo
	// Overages records the surplus of an overage count in the count's
	// transaction (ADR 0057). Optional: nil leaves an overage reported as a
	// discrepancy only.
	Overages ports.CountOverageRepo
}

// Execute counts the bin as one bin-wide quantity, with no per-SKU breakdown.
func (uc *RunCycleCount) Execute(ctx context.Context, binID shared.BinId, countedQty shared.Quantity) (CycleCountResult, error) {
	return uc.ExecuteWithLines(ctx, binID, countedQty, nil)
}

// ExecuteWithLines counts the bin with an optional per-SKU breakdown: lines
// must add up to countedQty and repeat no (sku, owner), or the count is
// refused before anything is read. The breakdown only names the stock of an
// overage; the bin-wide rules (shortfall marks units Unlocated) are unchanged.
func (uc *RunCycleCount) ExecuteWithLines(ctx context.Context, binID shared.BinId, countedQty shared.Quantity, lines []CountLine) (CycleCountResult, error) {
	if err := validateCountLines(countedQty, lines); err != nil {
		return CycleCountResult{}, err
	}
	units, err := uc.Stock.FindByBin(ctx, binID)
	if err != nil {
		return CycleCountResult{}, err
	}

	systemQty, locatable := locatableUnits(units)

	now := uc.Clock.Now()
	var result CycleCountResult

	err = uc.Levels.Atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		r, err := uc.settle(ctx, now, binID, countedQty, systemQty, locatable, lines)
		result = r
		return err
	})
	if err != nil {
		return CycleCountResult{}, err
	}

	return result, nil
}

// settle books one count against the bin inside the unit of work: a match
// completes it, an overage records OPEN CountOverages (ADR 0057), a shortfall
// marks units Unlocated.
func (uc *RunCycleCount) settle(ctx context.Context, now time.Time, binID shared.BinId, countedQty, systemQty shared.Quantity, locatable []*stock.StockUnit, lines []CountLine) (CycleCountResult, error) {
	if countedQty == systemQty {
		return uc.complete(ctx, now, binID, countedQty, systemQty, false)
	}
	// Refused before anything is published: the surplus must fit the 32-bit
	// quantity the ledger books once approved.
	if uc.Overages != nil && countedQty.GreaterThan(systemQty) && countedQty.Int()-systemQty.Int() > math.MaxInt32 {
		return CycleCountResult{}, ErrCountQuantityTooLarge
	}
	if err := uc.Events.Publish(ctx, shared.NewDiscrepancyDetected(now, binID, countedQty, systemQty)); err != nil {
		return CycleCountResult{}, err
	}
	if countedQty.GreaterThan(systemQty) {
		// Overage: more physically present than recorded. It books no
		// stock: each share of the surplus is recorded as an OPEN
		// CountOverage that ReconcileCountOverage approves (a unit is
		// booked) or rejects (ADR 0057).
		surplus, _ := countedQty.Sub(systemQty)
		countID, overages, err := uc.recordOverages(ctx, now, binID, locatable, lines, surplus)
		if err != nil {
			return CycleCountResult{}, err
		}
		r, err := uc.complete(ctx, now, binID, countedQty, systemQty, true)
		if err != nil {
			return CycleCountResult{}, err
		}
		r.CountID, r.Overages = countID, overages
		return r, nil
	}

	// Simplification: a unit touched by the shortfall is marked fully
	// Unlocated (rather than split across located/lost portions),
	// leaving finer-grained reconciliation to a follow-up stow/count.
	shortfall, _ := systemQty.Sub(countedQty)
	if err := uc.markShortfallUnlocated(ctx, binID, locatable, shortfall, now); err != nil {
		return CycleCountResult{}, err
	}
	return uc.complete(ctx, now, binID, countedQty, systemQty, true)
}

// locatableUnits sums the quantity of every located, still-present stock
// unit in a bin and collects those units for shortfall reconciliation:
// Unlocated and Removed units are not part of the bin's system quantity.
func locatableUnits(units []*stock.StockUnit) (shared.Quantity, []*stock.StockUnit) {
	systemQty := shared.Quantity(0)
	var locatable []*stock.StockUnit
	for _, unit := range units {
		if unit.State() == stock.StateUnlocated || unit.State() == stock.StateRemoved || unit.State() == stock.StateHeld {
			continue
		}
		systemQty = systemQty.Add(unit.Quantity())
		locatable = append(locatable, unit)
	}
	return systemQty, locatable
}

// markShortfallUnlocated flags locatable units as Unlocated, in order, until
// the counted shortfall is covered, persisting each unit and raising an
// ItemUnlocated event per unit with the portion it contributed to the
// shortfall.
func (uc *RunCycleCount) markShortfallUnlocated(ctx context.Context, binID shared.BinId, locatable []*stock.StockUnit, shortfall shared.Quantity, now time.Time) error {
	type pick struct {
		unit *stock.StockUnit
		take shared.Quantity
	}
	var picks []pick
	for _, unit := range locatable {
		if shortfall.Int() == 0 {
			break
		}
		take := unit.Quantity()
		if !shortfall.GreaterThan(take) {
			take = shortfall
		}
		picks = append(picks, pick{unit, take})
		shortfall, _ = shortfall.Sub(take)
	}
	// The units are chosen in locatable order and written in ascending id
	// (ADR 0059).
	sort.SliceStable(picks, func(i, j int) bool { return picks[i].unit.ID() < picks[j].unit.ID() })
	for _, p := range picks {
		unit, take := p.unit, p.take
		unit.MarkUnlocated()
		if err := uc.Stock.Save(ctx, unit); err != nil {
			return err
		}
		if err := uc.Levels.TrackFor(ctx, shared.BinLevelCount, binID, unit.SKU(), unit.OwnerRef()); err != nil {
			return err
		}
		if err := emptyContainerOfUnit(ctx, uc.Containers, uc.Events, uc.Clock, unit, shared.ContainerEmptiedUnlocated); err != nil {
			return err
		}
		if err := uc.Events.Publish(ctx, shared.NewItemUnlocated(now, unit.ID(), unit.SKU(), binID, take)); err != nil {
			return err
		}
	}
	return nil
}

// complete publishes CycleCountCompleted and assembles the use case's
// result for the caller.
func (uc *RunCycleCount) complete(ctx context.Context, now time.Time, binID shared.BinId, countedQty, systemQty shared.Quantity, discrepancy bool) (CycleCountResult, error) {
	if err := uc.Events.Publish(ctx, shared.NewCycleCountCompleted(now, binID, countedQty, systemQty, discrepancy)); err != nil {
		return CycleCountResult{}, err
	}
	return CycleCountResult{BinID: binID, CountedQty: countedQty, SystemQty: systemQty, Discrepancy: discrepancy}, nil
}
