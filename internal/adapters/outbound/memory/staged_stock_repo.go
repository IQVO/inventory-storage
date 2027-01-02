package memory

import (
	"context"
	"sync"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// StagedStockRepo is an in-memory ports.StagedStockRepo. Lock returns a copy
// and takes no lock across calls: the in-memory configuration has no
// transactions, so a concurrent stow and hold of one key are not serialised
// here (the Postgres repo serialises them on the row).
type StagedStockRepo struct {
	mu   sync.Mutex
	rows map[stagedKey]stagedRow
}

type stagedRow struct {
	quantity int
	lots     []stock.StagedLot
}

type stagedKey struct {
	sku   shared.SKU
	owner shared.OwnerRef
}

func NewStagedStockRepo() *StagedStockRepo {
	return &StagedStockRepo{rows: make(map[stagedKey]stagedRow)}
}

func (r *StagedStockRepo) Lock(_ context.Context, sku shared.SKU, owner shared.OwnerRef) (*stock.StagedStock, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	row := r.rows[stagedKey{sku, owner}]
	return stock.RehydrateStagedStock(sku, owner, row.quantity, row.lots...)
}

func (r *StagedStockRepo) Save(_ context.Context, s *stock.StagedStock) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rows[stagedKey{s.SKU(), s.OwnerRef()}] = stagedRow{quantity: s.Quantity(), lots: s.Lots()}
	return nil
}
