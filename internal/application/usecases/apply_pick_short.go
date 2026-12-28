package usecases

import (
	"context"
	"errors"
	"fmt"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// PickShortConsumer is the processed_events consumer name under which
// ApplyPickShort claims CloudEvents ids.
const PickShortConsumer = "pick-short-count"

// ErrMalformedPickShort: a short pick that can never be acted on.
var ErrMalformedPickShort = errors.New("malformed short pick report")

// PickShort is one PickShortReported, as decoded by the inbound adapter (wire
// values).
type PickShort struct {
	EventID string
	Bin     string
	SKU     string
}

// PickShortOutcome says what ApplyPickShort did with one event.
type PickShortOutcome string

const (
	// ShortDuplicate: this CloudEvents id was already applied.
	ShortDuplicate PickShortOutcome = "DUPLICATE"
	// ShortRaised: a count task was raised for the bin and SKU.
	ShortRaised PickShortOutcome = "RAISED"
	// ShortNotRaised: no policy asks for one, or the bin already has an OPEN task.
	ShortNotRaised PickShortOutcome = "NOT_RAISED"
)

// ApplyPickShort turns a short pick into a count task where the site policy
// asks for one (ADR 0067). It never changes the ledger. The CloudEvents id
// claim and the task commit in ONE UnitOfWork.
type ApplyPickShort struct {
	Tasks           *CountTasks
	ProcessedEvents ports.ProcessedEventRepo
	// UnitOfWork is optional: nil means "no transactional backing".
	UnitOfWork ports.UnitOfWork
}

// Execute handles one report. A deterministic problem returns an error wrapping
// ErrMalformedPickShort; any other error is transient.
func (uc *ApplyPickShort) Execute(ctx context.Context, in PickShort) (PickShortOutcome, error) {
	bin, err := shared.NewBinId(in.Bin)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrMalformedPickShort, err)
	}
	sku, err := shared.NewSKU(in.SKU)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrMalformedPickShort, err)
	}
	return applyClaimed(ctx, uc.UnitOfWork, uc.ProcessedEvents, PickShortConsumer, in.EventID, ShortDuplicate,
		func(ctx context.Context) (PickShortOutcome, error) {
			p, ok, err := uc.Tasks.automaticPolicy(ctx, bin)
			if err != nil || !ok || !p.ShortPickRecount {
				return ShortNotRaised, err
			}
			_, created, err := uc.Tasks.open(ctx, p, count.Record{BinID: bin, SKU: sku, Reason: count.ReasonShortPick})
			if err != nil || !created {
				return ShortNotRaised, err
			}
			return ShortRaised, nil
		})
}
