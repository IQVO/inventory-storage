// Package count holds the count programme (ADR 0063): the CountTask a person
// or a trigger raises for one bin, and the per-site CountPolicy that says which
// triggers are on. A count task never moves stock: the cycle count of the bin
// does.
package count

import (
	"errors"
	"fmt"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

var (
	// ErrTaskClosed: the task already left OPEN.
	ErrTaskClosed = errors.New("count task is already closed")
	// ErrInvalidTask: a task without id, site, bin or a due instant.
	ErrInvalidTask = errors.New("count task requires an id, a site, a bin and a due instant")
	// ErrInvalidState: a state filter outside OPEN, COMPLETED.
	ErrInvalidState = errors.New("invalid count task state")
)

// State is where a count task stands.
type State string

const (
	StateOpen      State = "OPEN"
	StateCompleted State = "COMPLETED"
)

// ParseState validates a wire value against the closed set.
func ParseState(v string) (State, error) {
	switch s := State(v); s {
	case StateOpen, StateCompleted:
		return s, nil
	}
	return "", fmt.Errorf("%w: %q (want OPEN or COMPLETED)", ErrInvalidState, v)
}

// Reason is why a task was raised.
type Reason string

const (
	ReasonManual       Reason = "MANUAL"
	ReasonLowAfterPick Reason = "LOW_AFTER_PICK"
	ReasonOverage      Reason = "OVERAGE"
	ReasonCadence      Reason = "CADENCE"
	ReasonObservation  Reason = "OBSERVATION"
	// ReasonShortPick: a picker could not take what the pick asked for (ADR 0067).
	ReasonShortPick Reason = "SHORT_PICK"
)

// Outcome is what the count that completed a task found.
type Outcome string

const (
	OutcomeMatch Outcome = "MATCH"
	OutcomeShort Outcome = "SHORT"
	OutcomeOver  Outcome = "OVER"
	// OutcomeRecountNeeded: the bin's level moved after the task was raised,
	// so the floor count was not booked (ADR 0066).
	OutcomeRecountNeeded Outcome = "RECOUNT_NEEDED"
)

// OutcomeOf compares a counted quantity with the ledger's.
func OutcomeOf(counted, system shared.Quantity) Outcome {
	switch {
	case counted == system:
		return OutcomeMatch
	case counted.GreaterThan(system):
		return OutcomeOver
	default:
		return OutcomeShort
	}
}

// Record is the persisted shape of a Task. SKU is empty when the task is about
// the whole bin; Outcome and ClosedAt are zero while it is OPEN.
type Record struct {
	ID       string
	SiteID   shared.SiteID
	BinID    shared.BinId
	SKU      shared.SKU
	Reason   Reason
	DueAt    time.Time
	Blind    bool
	State    State
	Outcome  Outcome
	RaisedAt time.Time
	ClosedAt time.Time
	Version  int
	// LevelVersion is the bin's level version when the task was raised
	// (ADR 0066); nil for a task raised before it was recorded.
	LevelVersion *int64
}

// Task is the CountTask aggregate: a request to count one bin.
type Task struct{ rec Record }

// NewTask opens a task from r's identity, site, bin, sku, reason, due instant,
// blindness and raise instant; its state, outcome and version are set here.
func NewTask(r Record) (*Task, error) {
	if r.ID == "" || r.SiteID == "" || r.BinID == "" || r.Reason == "" || r.DueAt.IsZero() {
		return nil, ErrInvalidTask
	}
	r.State, r.Outcome, r.ClosedAt, r.Version = StateOpen, "", time.Time{}, 1
	return &Task{rec: r}, nil
}

// Rehydrate rebuilds a Task from a persisted row.
func Rehydrate(r Record) *Task { return &Task{rec: r} }

// Record is the task's current state.
func (t *Task) Record() Record { return t.rec }

// Complete closes an OPEN task with what the count found.
func (t *Task) Complete(outcome Outcome, at time.Time) error {
	if t.rec.State != StateOpen {
		return ErrTaskClosed
	}
	t.rec.State, t.rec.Outcome, t.rec.ClosedAt = StateCompleted, outcome, at
	return nil
}

// Query filters a read of the tasks. Zero values mean "any"; Limit 0 means no
// limit. Tasks sort by (RaisedAt, ID).
type Query struct {
	SiteID shared.SiteID
	BinID  shared.BinId
	State  State
	After  *PageAfter
	Limit  int
}

// PageAfter is the keyset position of the last row of the previous page.
type PageAfter struct {
	RaisedAt time.Time
	ID       string
}
