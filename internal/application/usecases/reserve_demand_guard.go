package usecases

import (
	"context"
	"errors"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/reservation"
)

// errDemandHeld ends a commit scope without writing: the demand already
// holds what this request would create (ADR 0059).
var errDemandHeld = errors.New("usecases: the demand already holds this reservation")

// replayOf picks, among a demand's ACTIVE unexpired reservations, the one
// the request being committed would have created (nil = none).
type replayOf func(ctx context.Context, live []*reservation.Reservation) (*reservation.Reservation, error)

// lockDemand takes the demand lock for the current scope (ADR 0059). With
// no Guard wired nothing is serialised.
func (uc *ReserveStock) lockDemand(ctx context.Context, demandRef string) (func(), error) {
	if uc.Guard == nil {
		return func() {}, nil
	}
	return uc.Guard.Lock(ctx, demandRef)
}

// heldInScope re-reads demandRef's reservations inside the commit scope,
// after the demand lock, and returns the one this request replays. A
// reservation counts while it is ACTIVE and not past its timeout at now
// (the same instant rule as lazy expiry: at exactly expiresAt it is still
// live). Nothing is expired here: the pre-scope check already did that, and
// a reservation that timed out since then simply does not count.
func (uc *ReserveStock) heldInScope(ctx context.Context, demandRef string, now time.Time, match replayOf) (*reservation.Reservation, error) {
	existing, err := uc.Reservations.FindByDemandRef(ctx, demandRef)
	if err != nil {
		return nil, err
	}
	live := make([]*reservation.Reservation, 0, len(existing))
	for _, res := range existing {
		if res.Status() == reservation.StatusActive && !res.IsExpired(now) {
			live = append(live, res)
		}
	}
	return match(ctx, live)
}

// sameRequest is the replay rule of a quantity reservation.
func sameRequest(req ReserveRequest) replayOf {
	return func(_ context.Context, live []*reservation.Reservation) (*reservation.Reservation, error) {
		for _, res := range live {
			if isReplayOf(res, req.SKU, req.Quantity, req.LineNo, req.OwnerRef) {
				return res, nil
			}
		}
		return nil, nil
	}
}
