package usecases

import (
	"context"
	"errors"
	"sort"

	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// errReservedUnexplained: a unit's reserved quantity is not covered by the
// ACTIVE reservations allocated on it, so an exact split cannot move it.
var errReservedUnexplained = errors.New("reserved stock is not covered by active reservation allocations")

// shortfallPick is how much of one unit a shortfall takes.
type shortfallPick struct {
	unit *stock.StockUnit
	take shared.Quantity
}

// reservedMove is reserved eaches that left unit from for the lost unit to.
type reservedMove struct {
	from, to string
	qty      shared.Quantity
}

// wholeUnitPicks chooses units in locatable order until shortfall is covered.
func wholeUnitPicks(locatable []*stock.StockUnit, shortfall shared.Quantity) []shortfallPick {
	var picks []shortfallPick
	for _, unit := range locatable {
		if shortfall.Int() == 0 {
			break
		}
		take := min(unit.Quantity(), shortfall)
		picks = append(picks, shortfallPick{unit, take})
		shortfall -= take
	}
	return picks
}

// exactShortfallPicks chooses what an exact shortfall takes (ADR 0062): usable
// loose eaches first, so reservations are disturbed only when nothing else is
// left, then reserved loose eaches, then sealed cases.
func exactShortfallPicks(locatable []*stock.StockUnit, shortfall shared.Quantity) []shortfallPick {
	takes := make([]shared.Quantity, len(locatable))
	draw := func(available func(*stock.StockUnit) shared.Quantity) {
		for i, unit := range locatable {
			n := min(max(available(unit)-takes[i], 0), shortfall)
			takes[i] += n
			shortfall -= n
		}
	}
	draw(func(u *stock.StockUnit) shared.Quantity {
		if !u.IsLoose() {
			return 0
		}
		return u.Usable()
	})
	draw(func(u *stock.StockUnit) shared.Quantity {
		if !u.IsLoose() {
			return 0
		}
		return u.Quantity()
	})
	draw((*stock.StockUnit).Quantity)
	var picks []shortfallPick
	for i, unit := range locatable {
		if takes[i].Int() > 0 {
			picks = append(picks, shortfallPick{unit, takes[i]})
		}
	}
	return picks
}

// takeOut persists one pick and returns the unit now Unlocated: the picked
// unit itself, or, for a partial exact take of a loose unit, the unit split
// off it. A sealed case is never split (ADR 0045).
func (uc *RunCycleCount) takeOut(ctx context.Context, p shortfallPick) (*stock.StockUnit, reservedMove, error) {
	if !uc.ExactShortfall || !p.unit.IsLoose() || p.take == p.unit.Quantity() {
		p.unit.MarkUnlocated()
		return p.unit, reservedMove{}, uc.Stock.Save(ctx, p.unit)
	}
	id, err := uc.Stock.NextID(ctx)
	if err != nil {
		return nil, reservedMove{}, err
	}
	lost, reserved, err := p.unit.SplitOffUnlocated(id, p.take)
	if err != nil {
		return nil, reservedMove{}, err
	}
	if err := uc.Stock.Save(ctx, p.unit); err != nil {
		return nil, reservedMove{}, err
	}
	return lost, reservedMove{from: p.unit.ID(), to: id, qty: reserved}, uc.Stock.Save(ctx, lost)
}

// moveReserved re-points the allocations behind every move to its lost unit,
// newest reservation first so the oldest keep located stock, then writes each
// changed reservation once, in ascending id (ADR 0059).
func (uc *RunCycleCount) moveReserved(ctx context.Context, moves []reservedMove) error {
	changed := map[string]*reservation.Reservation{}
	for _, m := range moves {
		if err := uc.reassign(ctx, m, changed); err != nil {
			return err
		}
	}
	ids := make([]string, 0, len(changed))
	for id := range changed {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := uc.Allocations.SaveAllocations(ctx, changed[id]); err != nil {
			return err
		}
	}
	return nil
}

// reassign applies one move to the holders of its source unit, collecting the
// reservations it changed so each is written once.
func (uc *RunCycleCount) reassign(ctx context.Context, m reservedMove, changed map[string]*reservation.Reservation) error {
	holders, err := uc.Allocations.FindActiveByStockUnit(ctx, m.from)
	if err != nil {
		return err
	}
	left := m.qty
	for _, res := range holders {
		if earlier, ok := changed[res.ID()]; ok {
			res = earlier
		}
		if moved := res.MoveAllocation(m.from, m.to, left); moved.Int() > 0 {
			left -= moved
			changed[res.ID()] = res
		}
	}
	if left.Int() > 0 {
		return errReservedUnexplained
	}
	return nil
}
