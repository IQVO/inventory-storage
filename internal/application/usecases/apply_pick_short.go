package usecases

import (
	"context"
	"errors"
	"fmt"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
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
	// OrderRef is the order the pick served; empty when the producer does not
	// know it, and then nothing can be booked.
	OrderRef string
	// LineNo is the order line, when the producer sends it.
	LineNo *int
	Bin    string
	SKU    string
	// Picked is the eaches the picker did take, zero or more.
	Picked int
}

// PickShortResult is what one report did to the ledger and the count programme.
type PickShortResult struct {
	Outcome PickShortOutcome
	// Booked eaches left the ledger; Unbooked were reported picked but could
	// not be attributed to a live reservation (ADR 0068).
	Booked   int
	Unbooked int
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

// ApplyPickShort books the units a short pick did take (ADR 0068), then raises
// a count task where the site policy asks for one (ADR 0067). The CloudEvents
// id claim, the booking and the task commit in ONE UnitOfWork.
type ApplyPickShort struct {
	Tasks *CountTasks
	// Book is optional: nil leaves the ledger alone.
	Book            *BookShortPick
	ProcessedEvents ports.ProcessedEventRepo
	// UnitOfWork is optional: nil means "no transactional backing".
	UnitOfWork ports.UnitOfWork
}

// Execute handles one report. A deterministic problem returns an error wrapping
// ErrMalformedPickShort; any other error is transient.
func (uc *ApplyPickShort) Execute(ctx context.Context, in PickShort) (PickShortResult, error) {
	bin, err := shared.NewBinId(in.Bin)
	if err != nil {
		return PickShortResult{}, fmt.Errorf("%w: %w", ErrMalformedPickShort, err)
	}
	sku, err := shared.NewSKU(in.SKU)
	if err != nil {
		return PickShortResult{}, fmt.Errorf("%w: %w", ErrMalformedPickShort, err)
	}
	if in.Picked < 0 || (in.LineNo != nil && !reservation.ValidLineNo(*in.LineNo)) {
		return PickShortResult{}, fmt.Errorf("%w: picked quantity or line number out of range", ErrMalformedPickShort)
	}
	dup := PickShortResult{Outcome: ShortDuplicate}
	return applyClaimed(ctx, uc.UnitOfWork, uc.ProcessedEvents, PickShortConsumer, in.EventID, dup,
		func(ctx context.Context) (PickShortResult, error) {
			// Book first: the count task must record the level this leaves.
			booked, err := uc.Book.book(ctx, bin, sku, in)
			if err != nil {
				return PickShortResult{}, err
			}
			out, err := uc.raise(ctx, bin, sku)
			return PickShortResult{Outcome: out, Booked: booked, Unbooked: in.Picked - booked}, err
		})
}

func (uc *ApplyPickShort) raise(ctx context.Context, bin shared.BinId, sku shared.SKU) (PickShortOutcome, error) {
	p, ok, err := uc.Tasks.automaticPolicy(ctx, bin)
	if err != nil || !ok || !p.ShortPickRecount {
		return ShortNotRaised, err
	}
	_, created, err := uc.Tasks.open(ctx, p, count.Record{BinID: bin, SKU: sku, Reason: count.ReasonShortPick})
	if err != nil || !created {
		return ShortNotRaised, err
	}
	return ShortRaised, nil
}
