package usecases

import (
	"context"
	"time"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// DefaultReservationTimeout is used when a use case is constructed with a
// zero Timeout.
const DefaultReservationTimeout = 30 * time.Minute

// ReserveStock revocably binds a quantity of a SKU's usable inventory to
// demand. It does not bind to one specific StockUnit permanently: the
// allocation it draws from is recorded on the Reservation so a later revoke
// returns exactly that quantity, but a future reserve is free to draw from a
// different holding.
type ReserveStock struct {
	Stock        ports.StockRepo
	Reservations ports.ReservationRepo
	Events       ports.EventPublisher
	Clock        ports.Clock
	Metrics      ports.ReservationMetrics
	Timeout      time.Duration
	// UnitOfWork brackets every Save/Publish this use case makes
	// atomically (ADR 0017), including the ones expireAllIfDue/expireIfDue
	// make internally. Optional: nil means "no transactional backing".
	UnitOfWork ports.UnitOfWork
	// Levels raises BinStockLevelChanged (RESERVE, and REVOKE for lazily
	// expired reservations) in the same transaction (ADR 0040). Optional:
	// nil means "not emitted".
	Levels *BinLevelEmitter
	// Forward tells which bins are a SKU's forward pick faces, so the draw
	// takes the pick face before reserve storage (allocation.Order, ADR
	// 0050). Optional: nil means no forward face is known, every bin is a
	// reserve bin and only the deterministic tie-breakers order the draw.
	Forward ports.ForwardFaceReader
	// Guard serialises the requests of one demandRef: each runs as one
	// scope that takes the demand lock first (ADR 0059). Optional: nil means
	// not serialised.
	Guard ports.DemandGuard

	// scope is set on the copy a reservation scope runs on (scoped).
	scope *scopeWrites
}

func (uc *ReserveStock) Execute(ctx context.Context, sku shared.SKU, qty shared.Quantity, demandRef string) (*reservation.Reservation, error) {
	return uc.ExecuteForLine(ctx, sku, qty, demandRef, nil)
}

// ExecuteForLine is Execute for a reservation that names the order line it
// serves (decision 18, ADR 0036). lineNo is optional (nil = unknown, exactly
// Execute); a non-nil value below 1 is rejected with
// reservation.ErrInvalidLineNo before anything is read or written. The line
// is stored on the Reservation so the TaskCompleted consumer can confirm
// exactly the picked line.
func (uc *ReserveStock) ExecuteForLine(ctx context.Context, sku shared.SKU, qty shared.Quantity, demandRef string, lineNo *int) (*reservation.Reservation, error) {
	return uc.ExecuteFor(ctx, ReserveRequest{SKU: sku, Quantity: qty, DemandRef: demandRef, LineNo: lineNo})
}

// ReserveRequest is one quantity reservation. OwnerRef selects whose stock
// may be drawn on (ADR 0045): empty means fleet-owned stock ONLY, never "any
// owner", so a legacy caller can never allocate a seller's stock.
type ReserveRequest struct {
	SKU       shared.SKU
	Quantity  shared.Quantity
	DemandRef string
	LineNo    *int
	OwnerRef  shared.OwnerRef
}

// ExecuteFor reserves req.Quantity eaches of req.SKU from loose stock of
// req.OwnerRef. A sealed case is never drawn on: it is reserved whole by
// ReserveFullCases. Stock of another owner never satisfies the request.
func (uc *ReserveStock) ExecuteFor(ctx context.Context, req ReserveRequest) (*reservation.Reservation, error) {
	if err := validateReserveInput(req.Quantity, req.LineNo); err != nil {
		return nil, err
	}

	return uc.underDemandLock(ctx, req.DemandRef, func(ctx context.Context, r *ReserveStock) (decision, error) {
		return r.decide(ctx, req)
	})
}

// decide answers req under the demand lock: the ACTIVE reservation it
// replays, or a new reservation drawn on the SKU's stock (not yet saved).
func (uc *ReserveStock) decide(ctx context.Context, req ReserveRequest) (decision, error) {
	res, err := uc.activeReservationFor(ctx, req)
	if err != nil || res != nil {
		return decision{res: res}, err
	}
	uc.scope.expiryDone()

	units, err := uc.Stock.FindBySKU(ctx, req.SKU)
	if err != nil {
		return decision{}, err
	}

	allocations, touched, err := uc.allocate(ctx, req.SKU, units, req.Quantity, req.OwnerRef)
	if err != nil {
		return decision{}, err
	}

	id, err := uc.Reservations.NextID(ctx)
	if err != nil {
		return decision{}, err
	}

	now := uc.Clock.Now()
	res, err = reservation.NewForLine(id, req.SKU, req.Quantity, req.DemandRef, req.LineNo, allocations, now, uc.timeout())
	if err != nil {
		return decision{}, err
	}
	res.ForOwner(req.OwnerRef)
	return decision{res: res, touched: touched, now: now, fresh: true}, nil
}

func (uc *ReserveStock) timeout() time.Duration {
	if uc.Timeout <= 0 {
		return DefaultReservationTimeout
	}
	return uc.Timeout
}

// commit persists a freshly decided reservation inside the request's one
// scope (underDemandLock): every mutated StockUnit save, the Reservation save
// AND the event publish commit together (the audit's atomicity fix): a
// failure after the first stock decrement rolls back all of them, so a
// half-drawn reservation can never survive. Atomicity therefore does not
// depend on an outer transaction (e.g. the HTTP idempotency middleware's)
// already being on ctx.
func (uc *ReserveStock) commit(ctx context.Context, res *reservation.Reservation, touched []*stock.StockUnit, now time.Time) error {
	for _, unit := range touched {
		if err := uc.Stock.Save(ctx, unit); err != nil {
			return err
		}
		if err := uc.Levels.TrackFor(ctx, shared.BinLevelReserve, unit.BinID(), res.SKU(), unit.OwnerRef()); err != nil {
			return err
		}
	}
	if err := uc.Reservations.Save(ctx, res); err != nil {
		return err
	}
	return uc.Events.Publish(ctx, shared.NewStockReserved(now, res.ID(), res.SKU(), res.Quantity(), res.DemandRef()))
}

// validateReserveInput rejects a reserve request that can never succeed, before
// anything is read or written.
func validateReserveInput(qty shared.Quantity, lineNo *int) error {
	if qty.Int() <= 0 {
		return shared.ErrZeroQuantity
	}
	if lineNo != nil && !reservation.ValidLineNo(*lineNo) {
		return reservation.ErrInvalidLineNo
	}
	return nil
}

// activeReservationFor implements the idempotency guard for Execute:
// a client-side retry after a dropped response (e.g. the first call's
// Reservation was created and stock allocated, but the response never
// reached the caller) must not create a second Reservation and
// double-reserve stock for the same demandRef. If an ACTIVE reservation
// already exists for this demandRef AND the same (sku, quantity) -- see
// isReplayOf -- treat this call as the retry and hand back that same
// reservation instead of allocating again. A different SKU or quantity
// under the same demandRef is a different line of the same demand, never
// a retry. A demandRef
// legitimately has multiple reservations across its lifetime (revoke +
// retry), so this only short-circuits when an unresolved one is still open —
// once it's revoked/confirmed/expired, a new demandRef call is a genuine new
// reservation attempt, not a retry.
//
// The guarantee is per demandRef and hard: this read, its lazy expiry and
// the commit run under the demand lock in one scope (ADR 0059), so of two
// concurrent first attempts the later one reads the earlier one's committed
// reservation here and returns it. It returns nil when no ACTIVE
// reservation remains for demandRef.
func (uc *ReserveStock) activeReservationFor(ctx context.Context, req ReserveRequest) (*reservation.Reservation, error) {
	existing, err := uc.Reservations.FindByDemandRef(ctx, req.DemandRef)
	if err != nil {
		return nil, err
	}
	// Lazy expiry: this is a read of every reservation ever created
	// against demandRef, so it is a point where a timed-out ACTIVE
	// reservation must be resolved before being reasoned about — a
	// caller retrying against a demandRef whose only "active" match has
	// actually timed out must fall through to a genuine new reservation
	// attempt, not be handed back an expired one as if it were live.
	existing, err = expireAllIfDue(ctx, uc.UnitOfWork, uc.Levels, uc.Stock, uc.Reservations, uc.Events, uc.Clock, existing)
	if err != nil {
		return nil, err
	}
	for _, res := range existing {
		if res.Status() == reservation.StatusActive && isReplayOf(res, req.SKU, req.Quantity, req.LineNo, req.OwnerRef) {
			return res, nil
		}
	}
	return nil, nil
}

// isReplayOf reports whether res is what a replay of reserve(sku, qty,
// lineNo) would have created. A demandRef names a DEMAND (e.g. an order), and one
// demand legitimately holds several ACTIVE reservations at once -- one per
// order line / SKU. Matching on demandRef alone handed line 2's request
// back line 1's reservation (a different SKU), so every line after the
// first silently reserved nothing: its stock was never held, a backorder
// was reported as allocated, and cancelling the order revoked the same
// reservation twice (observed live in the warehouse-day simulation).
// Only an identical (sku, quantity) request is treated as the retry.
//
// When the request names its line (ADR 0036) the line must also agree, so
// two lines of one order that share SKU and quantity stay two reservations.
// An ACTIVE reservation with NO line (made before the field existed) still
// answers a line-aware retry: handing it back is the conservative choice
// over holding the same stock twice. A request without a line matches as it
// always did.
func isReplayOf(res *reservation.Reservation, sku shared.SKU, qty shared.Quantity, lineNo *int, owner shared.OwnerRef) bool {
	if res.SKU() != sku || res.Quantity() != qty || res.OwnerRef() != owner {
		return false
	}
	have := res.LineNo()
	if lineNo == nil || have == nil {
		return true
	}
	return *have == *lineNo
}
