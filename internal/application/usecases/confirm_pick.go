package usecases

import (
	"context"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// ConfirmPick consumes a reservation: reserved quantity is physically
// removed from its bin(s) and the corresponding bin capacity is released.
type ConfirmPick struct {
	Stock        ports.StockRepo
	Locations    ports.LocationRepo
	Reservations ports.ReservationRepo
	Events       ports.EventPublisher
	Clock        ports.Clock
	// UnitOfWork brackets every Save/Publish this use case makes
	// atomically (ADR 0017). Optional: nil means "no transactional backing".
	UnitOfWork ports.UnitOfWork
	// Levels raises BinStockLevelChanged (PICK) for every bin the pick
	// emptied, in the same transaction (ADR 0040). Optional: nil means
	// "not emitted".
	Levels *BinLevelEmitter
	// Containers empties the container of a sealed-case unit that a
	// confirmed whole-case pick removed (ADR 0045). Optional: nil leaves
	// containers untouched.
	Containers ports.ContainerRepo
}

func (uc *ConfirmPick) Execute(ctx context.Context, reservationID string) error {
	// Inside a ConfirmPicksForOrder batch every read and write goes through
	// the batch's ordered writes (ADR 0059).
	if w, ok := pickWritesFrom(ctx); ok {
		scoped, err := uc.over(w)
		if err != nil {
			return err
		}
		uc = scoped
	}
	res, err := uc.Reservations.FindByID(ctx, reservationID)
	if err != nil {
		return err
	}
	if res == nil {
		return ErrReservationNotFound
	}

	// Lazy expiry: a pick confirmation is also a reservation lookup, so a
	// reservation that has silently timed out (still ACTIVE in storage)
	// is transitioned to Expired here, its quantity returned to usable,
	// and ReservationExpired raised — Confirm(now) below then correctly
	// rejects it via ErrAlreadyResolved rather than never discovering the
	// timeout at all.
	res, err = expireIfDue(ctx, uc.UnitOfWork, uc.Levels, uc.Stock, uc.Reservations, uc.Events, uc.Clock, res)
	if err != nil {
		return err
	}

	now := uc.Clock.Now()
	if err := res.Confirm(now); err != nil {
		return err
	}

	return uc.Levels.Atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		// The pick's writes are held back and written bins, stock units,
		// reservation, each in ascending id; inside a batch the batch
		// writes them (ADR 0059).
		ctx, w, own := enterPickWrites(ctx)
		s, err := uc.over(w)
		if err != nil {
			return err
		}
		for _, alloc := range allocationsByUnitID(res) {
			if err := s.pickFromBin(ctx, alloc.StockUnitID, alloc.Quantity); err != nil {
				return err
			}
		}

		if err := s.Reservations.Save(ctx, res); err != nil {
			return err
		}

		if err := uc.Events.Publish(ctx, shared.NewStockPicked(now, res.ID(), res.SKU(), res.Quantity())); err != nil {
			return err
		}
		if !own {
			return nil
		}
		return w.flush(ctx)
	})
}

// pickFromBin physically removes qty from the stock unit identified by
// stockUnitID and releases the same quantity of capacity in that unit's bin,
// persisting both. It is one allocation's slice of the pick.
func (uc *ConfirmPick) pickFromBin(ctx context.Context, stockUnitID string, qty shared.Quantity) error {
	unit, err := uc.Stock.FindByID(ctx, stockUnitID)
	if err != nil {
		return err
	}
	if unit == nil {
		return ErrStockUnitNotFound
	}

	binID := unit.BinID()
	if err := unit.Pick(qty); err != nil {
		return err
	}
	if err := uc.Stock.Save(ctx, unit); err != nil {
		return err
	}
	if err := uc.Levels.TrackFor(ctx, shared.BinLevelPick, binID, unit.SKU(), unit.OwnerRef()); err != nil {
		return err
	}
	if unit.State() == stock.StateRemoved {
		if err := emptyContainerOfUnit(ctx, uc.Containers, uc.Events, uc.Clock, unit, shared.ContainerEmptiedPicked); err != nil {
			return err
		}
	}

	bin, err := uc.Locations.FindByID(ctx, binID)
	if err != nil {
		return err
	}
	if bin == nil {
		return ErrBinNotFound
	}
	if err := bin.Release(qty); err != nil {
		return err
	}
	return uc.Locations.Save(ctx, bin)
}
