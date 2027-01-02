package memory

import (
	"context"
	"sync"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// ShelfLifeRuleRepo is an in-memory ports.ShelfLifeRuleRepo.
type ShelfLifeRuleRepo struct {
	mu    sync.Mutex
	rules map[shared.SKU]stock.ShelfLifeRule
}

// NewShelfLifeRuleRepo builds an empty repository.
func NewShelfLifeRuleRepo() *ShelfLifeRuleRepo {
	return &ShelfLifeRuleRepo{rules: make(map[shared.SKU]stock.ShelfLifeRule)}
}

// Find returns the rule of sku.
func (r *ShelfLifeRuleRepo) Find(_ context.Context, sku shared.SKU) (stock.ShelfLifeRule, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rule, found := r.rules[sku]
	return rule, found, nil
}

// SaveIfNewer writes the rule when it is newer than the stored one.
func (r *ShelfLifeRuleRepo) SaveIfNewer(_ context.Context, rule stock.ShelfLifeRule) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if stored, found := r.rules[rule.SKU]; found && stored.Version >= rule.Version {
		return false, nil
	}
	r.rules[rule.SKU] = rule
	return true, nil
}
