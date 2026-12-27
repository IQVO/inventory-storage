package usecases

import (
	"context"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/count"
)

// cadenceBatch caps the tasks one sweep raises per site; the next sweep takes
// the rest.
const cadenceBatch = 500

// SweepCadence raises a CADENCE task for every occupied bin of a site with a
// cadence that has gone uncounted for the interval, and answers how many it
// raised. It does nothing while shortfalls are booked per unit.
func (uc *CountTasks) SweepCadence(ctx context.Context) (int, error) {
	if !uc.ExactShortfall {
		return 0, nil
	}
	policies, err := uc.Policies.ListCadence(ctx)
	if err != nil {
		return 0, err
	}
	raised := 0
	for _, p := range policies {
		n, err := uc.sweepSite(ctx, p)
		raised += n
		if err != nil {
			return raised, err
		}
	}
	return raised, nil
}

// sweepSite raises one site's due tasks, each in its own transaction so a
// sweep holds no lock across bins.
func (uc *CountTasks) sweepSite(ctx context.Context, p count.Policy) (int, error) {
	since := uc.Clock.Now().Add(-time.Duration(p.CadenceIntervalHours) * time.Hour)
	bins, err := uc.Tasks.DueBins(ctx, p.SiteID, since, cadenceBatch)
	if err != nil {
		return 0, err
	}
	raised := 0
	for _, bin := range bins {
		var created bool
		err := atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
			var err error
			_, created, err = uc.open(ctx, p, count.Record{BinID: bin, Reason: count.ReasonCadence})
			return err
		})
		if err != nil {
			return raised, err
		}
		if created {
			raised++
		}
	}
	return raised, nil
}
