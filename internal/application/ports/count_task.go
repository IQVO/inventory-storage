package ports

import (
	"context"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// CountTaskRepo persists CountTask aggregates (ADR 0063). At most one task per
// bin is OPEN.
type CountTaskRepo interface {
	// Insert stores a new OPEN task unless the bin already has one; it reports
	// whether it did.
	Insert(ctx context.Context, t *count.Task) (bool, error)
	// Update saves a loaded task, version-guarded (ADR 0019).
	Update(ctx context.Context, t *count.Task) error
	// FindByID returns nil, nil for an unknown id.
	FindByID(ctx context.Context, id string) (*count.Task, error)
	// FindOpenByBin returns nil, nil when the bin has no OPEN task.
	FindOpenByBin(ctx context.Context, bin shared.BinId) (*count.Task, error)
	// List returns the tasks matching q in (raised_at, id) order.
	List(ctx context.Context, q count.Query) ([]*count.Task, error)
	// NextID mints the id of a new task.
	NextID(ctx context.Context) (string, error)
	// MarkCounted records when a bin was last counted, for the cadence.
	MarkCounted(ctx context.Context, bin shared.BinId, at time.Time) error
	// DueBins returns at most limit occupied bins of site that have no OPEN
	// task and were neither counted nor tasked after since.
	DueBins(ctx context.Context, site shared.SiteID, since time.Time, limit int) ([]shared.BinId, error)
}

// CountPolicyRepo persists the per-site count policies (ADR 0063).
type CountPolicyRepo interface {
	Save(ctx context.Context, p count.Policy) error
	// Find reports false for a site without a policy.
	Find(ctx context.Context, site shared.SiteID) (count.Policy, bool, error)
	// ListCadence returns the policies with a cadence, by site.
	ListCadence(ctx context.Context) ([]count.Policy, error)
}
