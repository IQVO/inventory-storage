package usecases

import (
	"context"
	"errors"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// decision is what a reservation request decided under the demand lock:
// the ACTIVE reservation it replays (fresh false), or a new reservation with
// the stock units it drew on (fresh true).
type decision struct {
	res     *reservation.Reservation
	touched []*stock.StockUnit
	now     time.Time
	fresh   bool
}

// lockDemand takes the demand lock for the current scope (ADR 0059). With
// no Guard wired nothing is serialised.
func (uc *ReserveStock) lockDemand(ctx context.Context, demandRef string) (func(), error) {
	if uc.Guard == nil {
		return func() {}, nil
	}
	return uc.Guard.Lock(ctx, demandRef)
}

// underDemandLock runs one reservation request as ONE scope whose first
// statement is the demand lock (ADR 0059): the replay read, the lazy expiry
// of the demand's timed-out reservations, the stock read, the allocation and
// the commit all happen while it is held, also when the scope joins a
// request transaction (Idempotency-Key). A request of the same demand waits
// for the lock holding no row of this request, and then decides on what the
// holder committed: two identical requests hold the stock once, and no lazy
// expiry write ever precedes the demand lock.
//
// Every stock and reservation write of the scope is held back (scoped) and
// written after the decision: stock units in ascending id, then the
// reservations. Two requests of different demands therefore take their stock
// row locks in one global order and cannot deadlock; a request that decided
// on a row another request changed meanwhile gets ErrConcurrentModification.
//
// The outcome decides what is written:
//   - the decision succeeded: everything (expiry, draw, new reservation);
//   - a declared refusal (ErrInsufficientUsable, decided by the check that
//     precedes the draw): only the lazy expiry, as copied when it ended, so
//     no draw is ever written; without an outer request transaction it
//     commits, as it did when expiry ran in a scope of its own;
//   - any other error (including a half-done expiry or a failure after the
//     draw): nothing, and the error rolls the scope back.
func (uc *ReserveStock) underDemandLock(ctx context.Context, demandRef string, decide func(ctx context.Context, r *ReserveStock) (decision, error)) (*reservation.Reservation, error) {
	var (
		d       decision
		refusal error
	)
	release := func() {}
	defer func() { release() }()
	err := uc.Levels.Atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		unlock, err := uc.lockDemand(ctx, demandRef)
		if err != nil {
			return err
		}
		release = unlock
		r, writes := uc.scoped()
		var decideErr error
		d, decideErr = decide(ctx, r)
		switch {
		case decideErr == nil:
			if d.fresh {
				if err := r.commit(ctx, d.res, d.touched, d.now); err != nil {
					return err
				}
			}
			return writes.flushAll(ctx)
		case errors.Is(decideErr, ErrInsufficientUsable) && writes.expired:
			refusal = decideErr
			return writes.flushExpiry(ctx)
		default:
			return decideErr
		}
	})
	if err != nil {
		return nil, err
	}
	if refusal != nil {
		return nil, refusal
	}
	if d.fresh && uc.Metrics != nil {
		uc.Metrics.ReservationCreated(ctx)
	}
	return d.res, nil
}
