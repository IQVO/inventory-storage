package usecases

import (
	"context"
	"errors"
	"time"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

var (
	// ErrCountTaskNotFound: no count task has this id (ADR 0063).
	ErrCountTaskNotFound = errors.New("count task not found")
	// ErrCountPolicyNotFound: the site has no count policy.
	ErrCountPolicyNotFound = errors.New("count policy not found")
	// ErrCountShortfallModeUnit: an automatic trigger needs
	// COUNT_SHORTFALL_MODE=exact (ADR 0062).
	ErrCountShortfallModeUnit = errors.New("automatic count triggers require COUNT_SHORTFALL_MODE=exact")
	// ErrInvalidCountObservation: an observation request that cannot be compared.
	ErrInvalidCountObservation = errors.New("invalid count observation")
)

// CountTasks is the count programme (ADR 0063): it raises and closes count
// tasks and keeps the site policies. It never changes the ledger. A nil
// *CountTasks does nothing in the cycle count and pick hooks.
type CountTasks struct {
	Tasks     ports.CountTaskRepo
	Policies  ports.CountPolicyRepo
	Locations ports.LocationRepo
	Stock     ports.StockRepo
	Events    ports.EventPublisher
	Clock     ports.Clock
	// Versions stamps each task with the bin's level version, which booking a
	// floor count compares (ADR 0066). Optional while nothing books them.
	Versions ports.BinLevelVersions
	// UnitOfWork is optional: nil means "no transactional backing".
	UnitOfWork ports.UnitOfWork
	// ExactShortfall is COUNT_SHORTFALL_MODE=exact. While false no automatic
	// trigger raises anything, whatever a stored policy says.
	ExactShortfall bool
}

// Get returns one task.
func (uc *CountTasks) Get(ctx context.Context, id string) (*count.Task, error) {
	t, err := uc.Tasks.FindByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if t == nil {
		return nil, ErrCountTaskNotFound
	}
	return t, nil
}

// List returns the tasks matching q.
func (uc *CountTasks) List(ctx context.Context, q count.Query) ([]*count.Task, error) {
	return uc.Tasks.List(ctx, q)
}

// RaiseCountTaskCommand asks for a count by hand. SKU is optional; a zero DueAt
// takes the site policy's deadline; a nil Blind takes its blindness.
type RaiseCountTaskCommand struct {
	BinID shared.BinId
	SKU   shared.SKU
	DueAt time.Time
	Blind *bool
}

// Raise opens a MANUAL task for a registered bin of a known site. When the bin
// already has an OPEN task that one is returned and created is false.
func (uc *CountTasks) Raise(ctx context.Context, cmd RaiseCountTaskCommand) (task *count.Task, created bool, err error) {
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		bin, err := uc.Locations.FindByID(ctx, cmd.BinID)
		if err != nil {
			return err
		}
		if bin == nil {
			return ErrBinNotFound
		}
		site := bin.EffectiveSite()
		if site == "" {
			return ErrBinSiteUnknown
		}
		p, err := uc.policyOrDefault(ctx, site)
		if err != nil {
			return err
		}
		if cmd.Blind != nil {
			p.Blind = *cmd.Blind
		}
		task, created, err = uc.open(ctx, p, count.Record{
			BinID: cmd.BinID, SKU: cmd.SKU, Reason: count.ReasonManual, DueAt: cmd.DueAt,
		})
		return err
	})
	if err != nil {
		return nil, false, err
	}
	return task, created, nil
}

func (uc *CountTasks) policyOrDefault(ctx context.Context, site shared.SiteID) (count.Policy, error) {
	p, ok, err := uc.Policies.Find(ctx, site)
	if err != nil || ok {
		return p, err
	}
	return count.DefaultPolicy(site), nil
}

// open inserts a task under p and publishes CountTaskRaised. A bin that already
// has an OPEN task keeps it: nothing is written or published.
func (uc *CountTasks) open(ctx context.Context, p count.Policy, r count.Record) (*count.Task, bool, error) {
	id, err := uc.Tasks.NextID(ctx)
	if err != nil {
		return nil, false, err
	}
	now := uc.Clock.Now()
	r.ID, r.SiteID, r.Blind, r.RaisedAt = id, p.SiteID, p.Blind, now
	if r.DueAt.IsZero() {
		r.DueAt = p.DueAt(now)
	}
	if uc.Versions != nil {
		v, err := uc.Versions.BinVersion(ctx, r.BinID)
		if err != nil {
			return nil, false, err
		}
		r.LevelVersion = &v
	}
	t, err := count.NewTask(r)
	if err != nil {
		return nil, false, err
	}
	inserted, err := uc.Tasks.Insert(ctx, t)
	if err != nil {
		return nil, false, err
	}
	if !inserted {
		existing, err := uc.Tasks.FindOpenByBin(ctx, r.BinID)
		if err == nil && existing == nil {
			err = ErrConcurrentModification
		}
		return existing, false, err
	}
	ev := shared.NewCountTaskRaised(now, id, p.SiteID, r.BinID, r.SKU, string(r.Reason), r.DueAt, r.Blind)
	return t, true, uc.Events.Publish(ctx, ev)
}

// automaticPolicy is the policy a trigger in bin acts under: ok is false when
// nothing automatic may happen (unit shortfall mode, unknown site, no policy).
func (uc *CountTasks) automaticPolicy(ctx context.Context, binID shared.BinId) (count.Policy, bool, error) {
	if !uc.ExactShortfall {
		return count.Policy{}, false, nil
	}
	bin, err := uc.Locations.FindByID(ctx, binID)
	if err != nil || bin == nil || bin.EffectiveSite() == "" {
		return count.Policy{}, false, err
	}
	return uc.Policies.Find(ctx, bin.EffectiveSite())
}

// afterCount runs in a cycle count's transaction: it completes the bin's OPEN
// task, notes the count for the cadence, and raises an OVERAGE recount when the
// policy asks for one. A surplus that completed an OVERAGE task raises no other,
// so an undecided overage does not loop.
func (uc *CountTasks) afterCount(ctx context.Context, binID shared.BinId, counted, system shared.Quantity) error {
	if uc == nil {
		return nil
	}
	outcome := count.OutcomeOf(counted, system)
	closed, err := uc.completeOpen(ctx, binID, outcome)
	if err != nil {
		return err
	}
	p, ok, err := uc.automaticPolicy(ctx, binID)
	if err != nil || !ok {
		return err
	}
	if p.CadenceIntervalHours > 0 {
		if err := uc.Tasks.MarkCounted(ctx, binID, uc.Clock.Now()); err != nil {
			return err
		}
	}
	if outcome != count.OutcomeOver || !p.OverageRecount || closed == count.ReasonOverage {
		return nil
	}
	_, _, err = uc.open(ctx, p, count.Record{BinID: binID, Reason: count.ReasonOverage})
	return err
}

// completeOpen closes the bin's OPEN task, if any, and answers its reason.
func (uc *CountTasks) completeOpen(ctx context.Context, binID shared.BinId, outcome count.Outcome) (count.Reason, error) {
	t, err := uc.Tasks.FindOpenByBin(ctx, binID)
	if err != nil || t == nil {
		return "", err
	}
	now := uc.Clock.Now()
	if err := t.Complete(outcome, now); err != nil {
		return "", err
	}
	if err := uc.Tasks.Update(ctx, t); err != nil {
		return "", err
	}
	r := t.Record()
	return r.Reason, uc.Events.Publish(ctx, shared.NewCountTaskCompleted(now, r.ID, binID, string(outcome)))
}

// afterPick runs in a pick's transaction with the level it left behind.
func (uc *CountTasks) afterPick(ctx context.Context, binID shared.BinId, sku shared.SKU, onHand int) error {
	if uc == nil {
		return nil
	}
	p, ok, err := uc.automaticPolicy(ctx, binID)
	if err != nil || !ok || !p.LowAfterPick(onHand) {
		return err
	}
	_, _, err = uc.open(ctx, p, count.Record{BinID: binID, SKU: sku, Reason: count.ReasonLowAfterPick})
	return err
}
