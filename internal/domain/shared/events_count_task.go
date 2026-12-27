package shared

import "time"

// CountTaskRaised: a bin is to be counted (ADR 0063). It carries no expected
// quantity. SKU is empty when the whole bin is to be counted.
type CountTaskRaised struct {
	base
	CountTaskID string
	SiteID      SiteID
	BinID       BinId
	SKU         SKU
	Reason      string
	DueAt       time.Time
	Blind       bool
}

func NewCountTaskRaised(at time.Time, taskID string, site SiteID, bin BinId, sku SKU, reason string, dueAt time.Time, blind bool) CountTaskRaised {
	return CountTaskRaised{
		base: newBase("CountTaskRaised", at), CountTaskID: taskID, SiteID: site, BinID: bin, SKU: sku,
		Reason: reason, DueAt: dueAt, Blind: blind,
	}
}

// CountTaskCompleted: a cycle count of the bin settled its open task (ADR 0063).
type CountTaskCompleted struct {
	base
	CountTaskID string
	BinID       BinId
	Outcome     string
}

func NewCountTaskCompleted(at time.Time, taskID string, bin BinId, outcome string) CountTaskCompleted {
	return CountTaskCompleted{base: newBase("CountTaskCompleted", at), CountTaskID: taskID, BinID: bin, Outcome: outcome}
}
