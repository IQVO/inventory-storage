package count

import (
	"errors"
	"fmt"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// ErrInvalidPolicy: a policy setting outside its range.
var ErrInvalidPolicy = errors.New("invalid count policy")

const (
	// DefaultDueWithinMinutes is how long a task has when the policy, or its
	// absence, says nothing else: one day.
	DefaultDueWithinMinutes = 1440
	// maxDueWithinMinutes is 30 days.
	maxDueWithinMinutes = 43200
	// maxCadenceHours is one year.
	maxCadenceHours = 8760
)

// Policy is one site's count settings. The zero value has every automatic
// trigger off.
type Policy struct {
	SiteID shared.SiteID
	// LowAfterPickThreshold raises a task when a pick leaves a bin's level of
	// one SKU at or below it; nil is off, 0 is "the pick emptied it".
	LowAfterPickThreshold *int
	// OverageRecount raises a task when a cycle count finds a surplus.
	OverageRecount bool
	// ObservationRecount raises a task when an observation differs from the
	// ledger.
	ObservationRecount bool
	// ShortPickRecount raises a task when a pick from a bin is reported short.
	ShortPickRecount bool
	// CadenceIntervalHours raises a task for an occupied bin not counted for
	// this long; 0 is off.
	CadenceIntervalHours int
	// DueWithinMinutes is how long after being raised a task is due.
	DueWithinMinutes int
	// Blind tells the counter not to be shown the expected quantity.
	Blind bool
}

// DefaultPolicy is what a site without a policy behaves like.
func DefaultPolicy(site shared.SiteID) Policy {
	return Policy{SiteID: site, DueWithinMinutes: DefaultDueWithinMinutes, Blind: true}
}

// Validate refuses settings outside their range.
func (p Policy) Validate() error {
	switch {
	case p.SiteID == "":
		return fmt.Errorf("%w: a site is required", ErrInvalidPolicy)
	case p.LowAfterPickThreshold != nil && *p.LowAfterPickThreshold < 0:
		return fmt.Errorf("%w: lowAfterPickThreshold must not be negative", ErrInvalidPolicy)
	case p.CadenceIntervalHours < 0 || p.CadenceIntervalHours > maxCadenceHours:
		return fmt.Errorf("%w: cadenceIntervalHours must be between 0 and %d", ErrInvalidPolicy, maxCadenceHours)
	case p.DueWithinMinutes < 1 || p.DueWithinMinutes > maxDueWithinMinutes:
		return fmt.Errorf("%w: dueWithinMinutes must be between 1 and %d", ErrInvalidPolicy, maxDueWithinMinutes)
	}
	return nil
}

// Automatic reports whether any trigger is on.
func (p Policy) Automatic() bool {
	return p.LowAfterPickThreshold != nil || p.OverageRecount || p.ObservationRecount || p.ShortPickRecount || p.CadenceIntervalHours > 0
}

// LowAfterPick reports whether a pick that left onHand raises a task.
func (p Policy) LowAfterPick(onHand int) bool {
	return p.LowAfterPickThreshold != nil && onHand <= *p.LowAfterPickThreshold
}

// DueAt is the due instant of a task raised at at.
func (p Policy) DueAt(at time.Time) time.Time {
	return at.Add(time.Duration(p.DueWithinMinutes) * time.Minute)
}
