package usecases

import (
	"context"
	"fmt"

	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// MaxCountObservations is the most bins one observation request may carry.
const MaxCountObservations = 500

// CountObservation is what something saw in one bin, bin-wide.
type CountObservation struct {
	BinID    shared.BinId
	Observed shared.Quantity
}

// CountException is an observation that differs from the ledger. CountTaskID is
// the bin's OPEN task, empty when the bin has none.
type CountException struct {
	BinID       shared.BinId
	CountTaskID string
}

// Observe compares each observation with the bin's located quantity and reports
// only the differences, raising a task where the site policy asks for one. It
// never adjusts the ledger.
func (uc *CountTasks) Observe(ctx context.Context, observations []CountObservation) ([]CountException, error) {
	if err := validateObservations(observations); err != nil {
		return nil, err
	}
	var out []CountException
	err := atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		out = nil
		for _, o := range observations {
			e, differs, err := uc.observe(ctx, o)
			if err != nil {
				return err
			}
			if differs {
				out = append(out, e)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// validateObservations refuses an empty or oversized batch. A bin observed
// twice is compared twice.
func validateObservations(observations []CountObservation) error {
	if len(observations) == 0 || len(observations) > MaxCountObservations {
		return fmt.Errorf("%w: between 1 and %d observations are required", ErrInvalidCountObservation, MaxCountObservations)
	}
	return nil
}

func (uc *CountTasks) observe(ctx context.Context, o CountObservation) (CountException, bool, error) {
	bin, err := uc.Locations.FindByID(ctx, o.BinID)
	if err != nil {
		return CountException{}, false, err
	}
	if bin == nil {
		return CountException{}, false, ErrBinNotFound
	}
	units, err := uc.Stock.FindByBin(ctx, o.BinID)
	if err != nil {
		return CountException{}, false, err
	}
	if system, _ := locatableUnits(units); system == o.Observed {
		return CountException{}, false, nil
	}
	e := CountException{BinID: o.BinID}
	p, ok, err := uc.automaticPolicy(ctx, o.BinID)
	if err != nil {
		return e, false, err
	}
	var t *count.Task
	if ok && p.ObservationRecount {
		t, _, err = uc.open(ctx, p, count.Record{BinID: o.BinID, Reason: count.ReasonObservation})
	} else {
		t, err = uc.Tasks.FindOpenByBin(ctx, o.BinID)
	}
	if t != nil {
		e.CountTaskID = t.Record().ID
	}
	return e, true, err
}
