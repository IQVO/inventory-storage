package stock

import (
	"errors"
	"fmt"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

var (
	// ErrCountOverageClosed: the overage already left OPEN through a decision;
	// it accepts no further one (ADR 0057).
	ErrCountOverageClosed = errors.New("count overage already has a final decision")
	// ErrInvalidOverageDecision: a decision outside the closed set.
	ErrInvalidOverageDecision = errors.New("invalid count overage decision")
	// ErrInvalidOverageState: a state filter outside OPEN, APPROVED, REJECTED.
	ErrInvalidOverageState = errors.New("invalid count overage state")
	// ErrCountOverageSourceRequired: an overage must name its count, its bin
	// and a positive quantity.
	ErrCountOverageSourceRequired = errors.New("count overage requires an id, a count id, a bin and a positive quantity")
	// ErrOverageSKURequired: the count named no SKU for this overage, so the
	// approval must identify the counted stock.
	ErrOverageSKURequired = errors.New("approving a count overage requires the sku of the counted stock")
	// ErrOverageSKUMismatch: the approval named a SKU other than the one the
	// count recorded for this overage.
	ErrOverageSKUMismatch = errors.New("approval sku differs from the sku recorded by the count")
	// ErrOverageNoteTooLong: a decision note beyond MaxOverageNote characters.
	ErrOverageNoteTooLong = errors.New("decision note is too long")
)

// MaxOverageNote is the longest decision note, in characters.
const MaxOverageNote = 500

// OverageState is where a count overage stands: OPEN until a decision makes it
// APPROVED (booked as stock) or REJECTED (booked as nothing).
type OverageState string

const (
	OverageOpen     OverageState = "OPEN"
	OverageApproved OverageState = "APPROVED"
	OverageRejected OverageState = "REJECTED"
)

// ParseOverageState validates a wire value against the closed set.
func ParseOverageState(v string) (OverageState, error) {
	switch s := OverageState(v); s {
	case OverageOpen, OverageApproved, OverageRejected:
		return s, nil
	}
	return "", fmt.Errorf("%w: %q (want OPEN, APPROVED or REJECTED)", ErrInvalidOverageState, v)
}

// OverageDecision is the decision that settles an overage. The set is closed
// and wire-stable.
type OverageDecision string

const (
	// DecisionApprove books the counted surplus as stock.
	DecisionApprove OverageDecision = "APPROVE"
	// DecisionReject books nothing: the surplus was a miscount.
	DecisionReject OverageDecision = "REJECT"
)

// ParseOverageDecision validates a wire value against the closed set.
func ParseOverageDecision(v string) (OverageDecision, error) {
	switch d := OverageDecision(v); d {
	case DecisionApprove, DecisionReject:
		return d, nil
	}
	return "", fmt.Errorf("%w: %q (want APPROVE or REJECT)", ErrInvalidOverageDecision, v)
}

// OverageSource says what a cycle count found: the count, the bin and the
// surplus. SKU and OwnerRef are empty when the count carried no per-SKU
// breakdown; the approval then supplies the SKU.
type OverageSource struct {
	CountID  string
	BinID    shared.BinId
	SKU      shared.SKU
	OwnerRef shared.OwnerRef
	Quantity shared.Quantity
}

// OverageQuery filters a read of the overages. Zero values mean "any".
type OverageQuery struct {
	State OverageState
	BinID shared.BinId
	After *OveragePageAfter
	// Limit is the maximum number of rows to return; 0 means no limit.
	Limit int
}

// OveragePageAfter is the keyset position of the last row of the previous
// page: overages sort by (DetectedAt, ID).
type OveragePageAfter struct {
	DetectedAt time.Time
	ID         string
}

// CountOverage is a surplus a cycle count found in a bin: more physically
// present than the records say (ADR 0057). It is a claim awaiting a human
// decision, never stock: no usable-quantity read sees it until it is APPROVED,
// and then the stock unit it booked is an ordinary one.
type CountOverage struct {
	id          string
	source      OverageSource
	state       OverageState
	detectedAt  time.Time
	decidedAt   time.Time
	note        string
	stockUnitID string
	version     int
}

// NewCountOverage records source as an OPEN overage detected at detectedAt.
func NewCountOverage(id string, source OverageSource, detectedAt time.Time) (*CountOverage, error) {
	if id == "" || source.CountID == "" || source.BinID == "" || source.Quantity.Int() <= 0 {
		return nil, ErrCountOverageSourceRequired
	}
	return &CountOverage{id: id, source: source, state: OverageOpen, detectedAt: detectedAt, version: 1}, nil
}

// OverageRecord is the persisted shape of a CountOverage.
type OverageRecord struct {
	ID          string
	Source      OverageSource
	State       OverageState
	DetectedAt  time.Time
	DecidedAt   time.Time
	Note        string
	StockUnitID string
	Version     int
}

// RehydrateCountOverage rebuilds a CountOverage from a persisted row without
// re-validating it.
func RehydrateCountOverage(r OverageRecord) *CountOverage {
	return &CountOverage{
		id: r.ID, source: r.Source, state: r.State, detectedAt: r.DetectedAt, decidedAt: r.DecidedAt,
		note: r.Note, stockUnitID: r.StockUnitID, version: r.Version,
	}
}

func (o *CountOverage) ID() string                { return o.id }
func (o *CountOverage) CountID() string           { return o.source.CountID }
func (o *CountOverage) BinID() shared.BinId       { return o.source.BinID }
func (o *CountOverage) SKU() shared.SKU           { return o.source.SKU }
func (o *CountOverage) OwnerRef() shared.OwnerRef { return o.source.OwnerRef }
func (o *CountOverage) Quantity() shared.Quantity { return o.source.Quantity }
func (o *CountOverage) State() OverageState       { return o.state }
func (o *CountOverage) DetectedAt() time.Time     { return o.detectedAt }
func (o *CountOverage) DecidedAt() time.Time      { return o.decidedAt }
func (o *CountOverage) Note() string              { return o.note }

// StockUnitID is the unit an approval booked, empty until then.
func (o *CountOverage) StockUnitID() string { return o.stockUnitID }

// Version is the optimistic-concurrency version (ADR 0019), infrastructure
// only: no business rule reads it.
func (o *CountOverage) Version() int { return o.version }

// ResolveSKU is the guard an approval runs BEFORE it books anything: it
// refuses a closed overage, and answers the SKU of the stock to book: the one
// the count recorded, or supplied when the count recorded none. Supplying a
// different SKU than the recorded one is refused.
func (o *CountOverage) ResolveSKU(supplied shared.SKU) (shared.SKU, error) {
	if o.state != OverageOpen {
		return "", ErrCountOverageClosed
	}
	if o.source.SKU == "" {
		if supplied == "" {
			return "", ErrOverageSKURequired
		}
		return supplied, nil
	}
	if supplied != "" && supplied != o.source.SKU {
		return "", ErrOverageSKUMismatch
	}
	return o.source.SKU, nil
}

// Approve settles the overage as APPROVED at decidedAt: unitID is the stock
// unit the use case booked for the surplus of the SKU ResolveSKU answered.
func (o *CountOverage) Approve(supplied shared.SKU, unitID, note string, decidedAt time.Time) error {
	sku, err := o.ResolveSKU(supplied)
	if err != nil {
		return err
	}
	if err := checkOverageNote(note); err != nil {
		return err
	}
	o.source.SKU = sku
	o.stockUnitID = unitID
	o.settle(OverageApproved, note, decidedAt)
	return nil
}

// Reject settles the overage as REJECTED at decidedAt: nothing is booked.
func (o *CountOverage) Reject(note string, decidedAt time.Time) error {
	if o.state != OverageOpen {
		return ErrCountOverageClosed
	}
	if err := checkOverageNote(note); err != nil {
		return err
	}
	o.settle(OverageRejected, note, decidedAt)
	return nil
}

func (o *CountOverage) settle(state OverageState, note string, decidedAt time.Time) {
	o.state = state
	o.note = note
	o.decidedAt = decidedAt
}

func checkOverageNote(note string) error {
	if len([]rune(note)) > MaxOverageNote {
		return fmt.Errorf("%w: at most %d characters", ErrOverageNoteTooLong, MaxOverageNote)
	}
	return nil
}
