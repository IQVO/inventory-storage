package usecases

import (
	"context"
	"slices"
	"strings"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// BookShortPick removes from the ledger the units a short pick did take (ADR
// 0068). The unpicked remainder stays reserved: recovery is manual, as
// fulfillment-execution's ADR 0080 leaves it.
type BookShortPick struct {
	Stock        ports.StockRepo
	Locations    ports.LocationRepo
	Reservations ports.ReservationRepo
	// Allocations stores a reservation's new quantity, status and allocations.
	Allocations ports.AllocationReassigner
	Events      ports.EventPublisher
	Clock       ports.Clock
	UnitOfWork  ports.UnitOfWork
	// Levels and Containers are optional, as in ConfirmPick.
	Levels     *BinLevelEmitter
	Containers ports.ContainerRepo
}

// shortTake is the eaches to book from one allocation.
type shortTake struct {
	res    *reservation.Reservation
	unitID string
	qty    shared.Quantity
}

// book books up to in.Picked eaches and returns how many it did. Bins, stock
// units, reservations and containers are written in the ADR 0059 order.
func (uc *BookShortPick) book(ctx context.Context, bin shared.BinId, sku shared.SKU, in PickShort) (int, error) {
	if uc == nil || in.Picked == 0 || strings.TrimSpace(in.OrderRef) == "" {
		return 0, nil
	}
	booked := 0
	err := uc.Levels.Atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		booked = 0 // the closure may run again on a retried transaction
		takes, err := uc.plan(ctx, bin, sku, in)
		if err != nil || len(takes) == 0 {
			return err
		}
		ctx, writes, _ := enterPickWrites(ctx)
		changed, err := uc.take(ctx, writes, takes)
		if err != nil {
			return err
		}
		for _, t := range takes {
			booked += t.qty.Int()
		}
		return uc.write(ctx, writes, changed)
	})
	return booked, err
}

// take applies every take to the ledger and returns the changed reservations.
func (uc *BookShortPick) take(ctx context.Context, writes *pickWrites, takes []shortTake) ([]*reservation.Reservation, error) {
	pick, err := (&ConfirmPick{
		Stock: uc.Stock, Locations: uc.Locations, Reservations: uc.Reservations,
		Events: uc.Events, Clock: uc.Clock, Levels: uc.Levels, Containers: uc.Containers,
	}).over(writes)
	if err != nil {
		return nil, err
	}
	var changed []*reservation.Reservation
	totals := map[string]shared.Quantity{}
	for _, t := range takes {
		if err := pick.pickFromBin(ctx, t.unitID, t.qty); err != nil {
			return nil, err
		}
		if err := t.res.BookPicked(t.unitID, t.qty); err != nil {
			return nil, err
		}
		if _, seen := totals[t.res.ID()]; !seen {
			changed = append(changed, t.res)
		}
		totals[t.res.ID()] += t.qty
	}
	for _, res := range changed {
		ev := shared.NewStockPicked(uc.Clock.Now(), res.ID(), res.SKU(), totals[res.ID()])
		if err := uc.Events.Publish(ctx, ev); err != nil {
			return nil, err
		}
	}
	return changed, nil
}

// write flushes bins and stock units, then the reservations, then containers.
func (uc *BookShortPick) write(ctx context.Context, writes *pickWrites, changed []*reservation.Reservation) error {
	containers := writes.containers
	writes.containers = nil
	if err := writes.flush(ctx); err != nil {
		return err
	}
	for _, res := range changed {
		if err := uc.Allocations.SaveAllocations(ctx, res); err != nil {
			return err
		}
	}
	if containers == nil {
		return nil
	}
	return containers.flush(ctx)
}

// plan picks the eaches to book, in (reservation id, stock unit id) order. It
// books nothing when a matching reservation also holds another bin: the report
// carries one quantity for the task, so where it was taken from is unknown.
func (uc *BookShortPick) plan(ctx context.Context, bin shared.BinId, sku shared.SKU, in PickShort) ([]shortTake, error) {
	candidates, err := uc.candidates(ctx, sku, in)
	if err != nil {
		return nil, err
	}
	left := shared.Quantity(in.Picked)
	var takes []shortTake
	for _, res := range candidates {
		units, elsewhere, err := uc.unitsIn(ctx, bin, res)
		if err != nil {
			return nil, err
		}
		if len(units) > 0 && elsewhere {
			return nil, nil
		}
		for _, a := range allocationsByUnitID(res) {
			qty := takeable(units[a.StockUnitID], a.Quantity, left)
			if qty > 0 {
				takes = append(takes, shortTake{res: res, unitID: a.StockUnitID, qty: qty})
				left -= qty
			}
		}
	}
	return takes, nil
}

// takeable is how many of allocated eaches on unit can be booked out of left.
// A unit a count wrote off (or held) is not drawn; a sealed case goes whole.
func takeable(unit *stock.StockUnit, allocated, left shared.Quantity) shared.Quantity {
	if unit == nil || unit.State() == stock.StateUnlocated || unit.State() == stock.StateHeld {
		return 0
	}
	if !unit.IsLoose() && allocated.GreaterThan(left) {
		return 0
	}
	return min(allocated, left)
}

// unitsIn returns res's allocated units that sit in bin, and whether it also
// holds stock in another bin.
func (uc *BookShortPick) unitsIn(ctx context.Context, bin shared.BinId, res *reservation.Reservation) (map[string]*stock.StockUnit, bool, error) {
	units, elsewhere := map[string]*stock.StockUnit{}, false
	for _, a := range res.Allocations() {
		unit, err := uc.Stock.FindByID(ctx, a.StockUnitID)
		if err != nil {
			return nil, false, err
		}
		if unit == nil {
			return nil, false, ErrStockUnitNotFound
		}
		if unit.BinID() != bin {
			elsewhere = true
			continue
		}
		units[a.StockUnitID] = unit
	}
	return units, elsewhere, nil
}

// candidates are the order's live reservations of sku the report can mean:
// those of its line, else (as ADR 0036) those that carry no line. A timed-out
// one is left for lazy expiry (ADR 0003).
func (uc *BookShortPick) candidates(ctx context.Context, sku shared.SKU, in PickShort) ([]*reservation.Reservation, error) {
	all, err := uc.Reservations.FindByDemandRef(ctx, in.OrderRef)
	if err != nil {
		return nil, err
	}
	if in.LineNo != nil {
		if line := forLine(all, *in.LineNo); len(line) > 0 {
			all = line
		} else {
			all = withoutLine(all)
		}
	}
	all = slices.DeleteFunc(slices.Clone(all), func(r *reservation.Reservation) bool {
		return r.Status() != reservation.StatusActive || r.IsExpired(uc.Clock.Now()) || r.SKU() != sku
	})
	slices.SortFunc(all, func(a, b *reservation.Reservation) int { return strings.Compare(a.ID(), b.ID()) })
	return all, nil
}
