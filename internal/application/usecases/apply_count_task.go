package usecases

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// CountTaskType is the task_type fulfillment-execution publishes on
// TaskCompleted for a bin count (ADR 0066).
const CountTaskType = "COUNT"

// CountTaskConsumer is the processed_events consumer name under which
// ApplyCountTask claims CloudEvents ids.
const CountTaskConsumer = "task-completed-count"

// ErrMalformedCountTask: a COUNT completion that can never be booked.
var ErrMalformedCountTask = errors.New("malformed COUNT task completion")

// CountTaskCompletion is one TaskCompleted for a COUNT task, as decoded by the
// inbound adapter (wire values).
type CountTaskCompletion struct {
	EventID  string
	TaskID   string
	CountRef string
	FromBin  string
	SKU      string
	// Counted is what the operator counted; nil when absent, 0 is an empty bin.
	Counted *int
}

// CountTaskOutcome says what ApplyCountTask did with one event.
type CountTaskOutcome string

const (
	// CountDuplicate: this CloudEvents id was already applied.
	CountDuplicate CountTaskOutcome = "DUPLICATE"
	// CountAlreadyClosed: the count task had already left OPEN.
	CountAlreadyClosed CountTaskOutcome = "ALREADY_CLOSED"
	// CountRecountNeeded: the bin moved, nothing was booked, a new task is open.
	CountRecountNeeded CountTaskOutcome = "RECOUNT_NEEDED"
	// CountBooked: the count was booked as a cycle count of the bin.
	CountBooked CountTaskOutcome = "BOOKED"
)

// ApplyCountTask books the result of a floor count (ADR 0066) through
// RunCycleCount, which completes the count task. The CloudEvents id claim and
// every write commit in ONE UnitOfWork.
type ApplyCountTask struct {
	Count *RunCycleCount
	// Tasks must carry Versions.
	Tasks           *CountTasks
	ProcessedEvents ports.ProcessedEventRepo
	// UnitOfWork is optional: nil means "no transactional backing".
	UnitOfWork ports.UnitOfWork
}

// Execute handles one completion. A deterministic problem returns an error
// wrapping ErrMalformedCountTask; any other error is transient.
func (uc *ApplyCountTask) Execute(ctx context.Context, in CountTaskCompletion) (CountTaskOutcome, error) {
	if in.CountRef == "" || in.Counted == nil || *in.Counted < 0 || *in.Counted > math.MaxInt32 {
		return "", fmt.Errorf("%w: count_ref and a counted_quantity from 0 to %d are required", ErrMalformedCountTask, math.MaxInt32)
	}
	counted := shared.Quantity(*in.Counted)
	return applyClaimed(ctx, uc.UnitOfWork, uc.ProcessedEvents, CountTaskConsumer, in.EventID, CountDuplicate,
		func(ctx context.Context) (CountTaskOutcome, error) {
			return uc.book(ctx, in, counted)
		})
}

func (uc *ApplyCountTask) book(ctx context.Context, in CountTaskCompletion, counted shared.Quantity) (CountTaskOutcome, error) {
	t, err := uc.Tasks.Tasks.FindByID(ctx, in.CountRef)
	if err != nil {
		return "", err
	}
	if t == nil {
		return "", fmt.Errorf("%w: unknown count task", ErrMalformedCountTask)
	}
	rec := t.Record()
	if in.FromBin != rec.BinID.String() || (in.SKU != "" && in.SKU != rec.SKU.String()) {
		return "", fmt.Errorf("%w: from_bin or sku differs from the count task's", ErrMalformedCountTask)
	}
	if rec.State != count.StateOpen {
		return CountAlreadyClosed, nil
	}
	moved, err := uc.moved(ctx, rec)
	if err != nil {
		return "", err
	}
	if moved {
		return CountRecountNeeded, uc.Tasks.recount(ctx, t)
	}
	if rec.SKU != "" {
		return CountBooked, uc.Count.bookForSKU(ctx, rec.BinID, rec.SKU, counted)
	}
	_, err = uc.Count.Execute(ctx, rec.BinID, counted)
	return CountBooked, err
}

// moved reports whether the bin's level changed since the task was raised. A
// task that recorded no version cannot be vouched for.
func (uc *ApplyCountTask) moved(ctx context.Context, rec count.Record) (bool, error) {
	if rec.LevelVersion == nil {
		return true, nil
	}
	v, err := uc.Tasks.Versions.BinVersion(ctx, rec.BinID)
	return v != *rec.LevelVersion, err
}

// recount closes t as RECOUNT_NEEDED and raises its successor, in the caller's
// transaction.
func (uc *CountTasks) recount(ctx context.Context, t *count.Task) error {
	now := uc.Clock.Now()
	if err := t.Complete(count.OutcomeRecountNeeded, now); err != nil {
		return err
	}
	if err := uc.Tasks.Update(ctx, t); err != nil {
		return err
	}
	old := t.Record()
	done := shared.NewCountTaskCompleted(now, old.ID, old.BinID, string(count.OutcomeRecountNeeded))
	if err := uc.Events.Publish(ctx, done); err != nil {
		return err
	}
	p, err := uc.policyOrDefault(ctx, old.SiteID)
	if err != nil {
		return err
	}
	p.Blind = old.Blind
	_, _, err = uc.open(ctx, p, count.Record{BinID: old.BinID, SKU: old.SKU, Reason: old.Reason})
	return err
}
