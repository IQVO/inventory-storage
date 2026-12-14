package usecases

import (
	"context"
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
// A refusal decided before any reservation write (e.g. insufficient usable
// stock) still commits the lazy expiry the scope made, as it did when expiry
// ran in a scope of its own.
func (uc *ReserveStock) underDemandLock(ctx context.Context, demandRef string, decide func(ctx context.Context) (decision, error)) (*reservation.Reservation, error) {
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
		if d, refusal = decide(ctx); refusal != nil || !d.fresh {
			return nil
		}
		return uc.commit(ctx, d.res, d.touched, d.now)
	})
	if refusal != nil {
		return nil, refusal
	}
	if err != nil {
		return nil, err
	}
	if d.fresh && uc.Metrics != nil {
		uc.Metrics.ReservationCreated(ctx)
	}
	return d.res, nil
}
