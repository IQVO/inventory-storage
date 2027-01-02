package usecases

import (
	"context"
	"errors"
	"fmt"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// ProductMasterShelfLifeConsumer is the processed_events consumer name under
// which ApplyShelfLifeRule claims CloudEvents ids.
const ProductMasterShelfLifeConsumer = "product-master-shelf-life"

// ErrMalformedShelfLifeRule marks a ProductShelfLifeDeclared that can never be
// applied. It is deterministic: the consumer logs it and commits past it.
var ErrMalformedShelfLifeRule = errors.New("malformed product-master shelf-life rule")

// ShelfLifeUpdate is one ProductShelfLifeDeclared, as decoded by the inbound
// adapter (wire values, not yet validated).
type ShelfLifeUpdate struct {
	EventID            string
	SKU                string
	DateBasis          string
	TotalShelfLifeDays int
	MinDaysAtReceipt   int
	MinDaysAtShip      int
	Version            int64
}

// ApplyShelfLifeRule keeps the local copy of a product's shelf-life rule in
// step with product-master (ADR 0069). The event is the full state, applied
// only when newer. It raises no domain event.
type ApplyShelfLifeRule struct {
	Rules           ports.ShelfLifeRuleRepo
	ProcessedEvents ports.ProcessedEventRepo
	// UnitOfWork brackets the claim and the write. Optional.
	UnitOfWork ports.UnitOfWork
}

// Execute validates u and applies it.
func (uc *ApplyShelfLifeRule) Execute(ctx context.Context, u ShelfLifeUpdate) (ApplyOutcome, error) {
	rule := stock.ShelfLifeRule{
		SKU: shared.SKU(u.SKU), Basis: stock.DateBasis(u.DateBasis), TotalShelfLifeDays: u.TotalShelfLifeDays,
		MinDaysAtReceipt: u.MinDaysAtReceipt, MinDaysAtShip: u.MinDaysAtShip, Version: u.Version,
	}
	if u.EventID == "" {
		return "", fmt.Errorf("%w: empty event id", ErrMalformedShelfLifeRule)
	}
	if err := rule.Validate(); err != nil {
		return "", fmt.Errorf("%w: %w", ErrMalformedShelfLifeRule, err)
	}

	outcome := ClassificationDuplicate
	err := atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		claimed, err := uc.ProcessedEvents.Claim(ctx, ProductMasterShelfLifeConsumer, u.EventID)
		if err != nil || !claimed {
			return err
		}
		applied, err := uc.Rules.SaveIfNewer(ctx, rule)
		outcome = ClassificationStale
		if applied {
			outcome = ClassificationApplied
		}
		return err
	})
	if err != nil {
		return "", err
	}
	return outcome, nil
}
