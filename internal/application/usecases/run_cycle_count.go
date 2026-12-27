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
	// ExactShortfall is COUNT_SHORTFALL_MODE=exact (ADR 0062): a shortfall
	// removes exactly the missing eaches, splitting a unit when needed. False
	// (the default) marks every touched unit wholly Unlocated.
	ExactShortfall bool
	// Allocations re-points the reservations of reserved eaches an exact
	// shortfall splits off. Required when ExactShortfall is set.
	Allocations ports.AllocationReassigner
	// Tasks completes the bin's open count task and applies the count
	// triggers, in the count's transaction (ADR 0063). Optional.
	Tasks *CountTasks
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
		if err != nil {
			return err
		}
		return uc.Tasks.afterCount(ctx, binID, countedQty, systemQty)
	})
	if err != nil {
		return CycleCountResult{}, err
	}

	return result, nil
}

// bookForSKU books a count of one SKU of the bin (ADR 0066). The bin's other
// stock is taken as unchanged, so the published quantities stay bin-wide, and
// only units of sku can be marked Unlocated or named by an overage.
func (uc *RunCycleCount) bookForSKU(ctx context.Context, binID shared.BinId, sku shared.SKU, counted shared.Quantity) error {
	units, err := uc.Stock.FindByBin(ctx, binID)
	if err != nil {
		return err
	}
	binQty, locatable := locatableUnits(units)
	var ofSKU []*stock.StockUnit
	skuQty := shared.Quantity(0)
	owners := map[shared.OwnerRef]bool{}
	for _, u := range locatable {
		if u.SKU() == sku {
			ofSKU = append(ofSKU, u)
			skuQty = skuQty.Add(u.Quantity())
			owners[u.OwnerRef()] = true
		}
	}
	countedBin := shared.Quantity(binQty.Int() - skuQty.Int() + counted.Int())
	// An overage names the SKU only when one owner can be attributed.
	var lines []CountLine
	if len(owners) <= 1 {
		line := CountLine{SKU: sku, Counted: counted}
		for owner := range owners {
			line.OwnerRef = owner
		}
		lines = []CountLine{line}
	}
	now := uc.Clock.Now()
	return uc.Levels.Atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		if _, err := uc.settle(ctx, now, binID, countedBin, binQty, ofSKU, lines); err != nil {
			return err
		}
		return uc.Tasks.afterCount(ctx, binID, countedBin, binQty)
	})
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

// markShortfallUnlocated flags stock as Unlocated until the counted shortfall
// is covered, persisting each unit and raising an ItemUnlocated event per unit
// with the portion it contributed to the shortfall. A unit the shortfall only
// partly consumes is marked wholly Unlocated, or with ExactShortfall split
// (ADR 0062).
func (uc *RunCycleCount) markShortfallUnlocated(ctx context.Context, binID shared.BinId, locatable []*stock.StockUnit, shortfall shared.Quantity, now time.Time) error {
	choose := wholeUnitPicks
	if uc.ExactShortfall {
		choose = exactShortfallPicks
	}
	picks := choose(locatable, shortfall)
	// The units are chosen in pick order and written in ascending id
	// (ADR 0059).
	sort.SliceStable(picks, func(i, j int) bool { return picks[i].unit.ID() < picks[j].unit.ID() })
	var moves []reservedMove
	for _, p := range picks {
		unit, move, err := uc.takeOut(ctx, p)
		if err != nil {
			return err
		}
		if move.qty.Int() > 0 {
			moves = append(moves, move)
		}
		if err := uc.Levels.TrackFor(ctx, shared.BinLevelCount, binID, unit.SKU(), unit.OwnerRef()); err != nil {
			return err
		}
		if err := emptyContainerOfUnit(ctx, uc.Containers, uc.Events, uc.Clock, unit, shared.ContainerEmptiedUnlocated); err != nil {
			return err
		}
		if err := uc.Events.Publish(ctx, shared.NewItemUnlocated(now, unit.ID(), unit.SKU(), binID, p.take)); err != nil {
			return err
		}
	}
	// Reservations are written after every stock unit (ADR 0059).
	return uc.moveReserved(ctx, moves)
}

// complete publishes CycleCountCompleted and assembles the use case's
// result for the caller.
func (uc *RunCycleCount) complete(ctx context.Context, now time.Time, binID shared.BinId, countedQty, systemQty shared.Quantity, discrepancy bool) (CycleCountResult, error) {
	if err := uc.Events.Publish(ctx, shared.NewCycleCountCompleted(now, binID, countedQty, systemQty, discrepancy)); err != nil {
		return CycleCountResult{}, err
	}
	return CycleCountResult{BinID: binID, CountedQty: countedQty, SystemQty: systemQty, Discrepancy: discrepancy}, nil
}
