package ports

import (
	"context"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// ShelfLifeRuleRepo is the local copy of product-master's shelf-life rules
// (ADR 0069).
type ShelfLifeRuleRepo interface {
	// Find returns the rule of sku; false when none was ever received.
	Find(ctx context.Context, sku shared.SKU) (stock.ShelfLifeRule, bool, error)
	// SaveIfNewer writes the rule when its version is greater than the stored
	// one and reports whether it did.
	SaveIfNewer(ctx context.Context, rule stock.ShelfLifeRule) (bool, error)
}
