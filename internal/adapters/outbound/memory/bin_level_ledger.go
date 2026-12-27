package memory

import (
	"context"
	"sort"
	"sync"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// binSku is the key of one level: a SKU in a bin.
type binSku struct {
	bin   shared.BinId
	sku   shared.SKU
	owner shared.OwnerRef
}

// BinLevelLedger is the in-memory ports.BinLevelLedger: it keeps the
// per-(bin, sku) versions in a map and reads the levels from the in-memory
// stock repo. It has no transactions, so a rolled-back change cannot roll its
// bump back; that is acceptable for unit tests and local runs without a
// database (the Postgres adapter is the contract for production).
type BinLevelLedger struct {
	mu       sync.Mutex
	stock    *StockRepo
	versions map[binSku]int64
}

// NewBinLevelLedger builds a ledger reading levels from stock.
func NewBinLevelLedger(stock *StockRepo) *BinLevelLedger {
	return &BinLevelLedger{stock: stock, versions: make(map[binSku]int64)}
}

// Advance implements ports.BinLevelLedger.
func (l *BinLevelLedger) Advance(ctx context.Context, bin shared.BinId, sku shared.SKU, owner shared.OwnerRef) (shared.BinLevel, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	units, err := l.stock.FindByBin(ctx, bin)
	if err != nil {
		return shared.BinLevel{}, err
	}
	var level shared.BinLevel
	for _, unit := range units {
		if unit.SKU() != sku || unit.OwnerRef() != owner || unit.State() == stock.StateUnlocated || unit.State() == stock.StateRemoved || unit.State() == stock.StateHeld {
			continue
		}
		level.OnHand = level.OnHand.Add(unit.Quantity())
		level.Reserved = level.Reserved.Add(unit.Reserved())
	}
	key := binSku{bin: bin, sku: sku, owner: owner}
	l.versions[key]++
	level.Version = l.versions[key]
	return level, nil
}

// BinVersion implements ports.BinLevelVersions.
func (l *BinLevelLedger) BinVersion(_ context.Context, bin shared.BinId) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var sum int64
	for key, v := range l.versions {
		if key.bin == bin {
			sum += v
		}
	}
	return sum, nil
}

var (
	_ ports.BinLevelLedger   = (*BinLevelLedger)(nil)
	_ ports.BinLevelVersions = (*BinLevelLedger)(nil)
)

// ListLevelPairsAfter implements ports.LevelPairs (ADR 0056): the union of
// the stocked pairs and every pair this ledger has versioned, so a pair that
// published a level and went to zero is re-emitted at 0.
func (l *BinLevelLedger) ListLevelPairsAfter(_ context.Context, after shared.BinLevelPair, limit int) ([]shared.BinLevelPair, error) {
	l.mu.Lock()
	known := l.stock.stockedPairs()
	for key := range l.versions {
		known[shared.BinLevelPair{Bin: key.bin, SKU: key.sku, Owner: key.owner}] = true
	}
	l.mu.Unlock()
	pairs := make([]shared.BinLevelPair, 0, len(known))
	for p := range known {
		if pairLess(after, p) {
			pairs = append(pairs, p)
		}
	}
	sort.Slice(pairs, func(i, j int) bool { return pairLess(pairs[i], pairs[j]) })
	if limit > 0 && len(pairs) > limit {
		pairs = pairs[:limit]
	}
	return pairs, nil
}

var _ ports.LevelPairs = (*BinLevelLedger)(nil)
