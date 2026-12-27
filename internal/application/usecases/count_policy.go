package usecases

import (
	"context"

	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// SetPolicy stores a site's count policy, replacing the previous one. A policy
// with an automatic trigger is refused while shortfalls are booked per unit.
func (uc *CountTasks) SetPolicy(ctx context.Context, p count.Policy) error {
	if err := p.Validate(); err != nil {
		return err
	}
	if p.Automatic() && !uc.ExactShortfall {
		return ErrCountShortfallModeUnit
	}
	return uc.Policies.Save(ctx, p)
}

// Policy returns a site's count policy.
func (uc *CountTasks) Policy(ctx context.Context, site shared.SiteID) (count.Policy, error) {
	p, ok, err := uc.Policies.Find(ctx, site)
	if err != nil {
		return count.Policy{}, err
	}
	if !ok {
		return count.Policy{}, ErrCountPolicyNotFound
	}
	return p, nil
}
