package memory

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// CountOverageRepo is an in-memory ports.CountOverageRepo. Like the Postgres
// adapter it guards updates by version (ADR 0019): a save of an existing
// overage must carry the version the stored row has.
type CountOverageRepo struct {
	mu      sync.Mutex
	rows    map[string]stock.OverageRecord
	nextID  int
	nextCnt int
}

func NewCountOverageRepo() *CountOverageRepo {
	return &CountOverageRepo{rows: make(map[string]stock.OverageRecord)}
}

func recordOf(o *stock.CountOverage) stock.OverageRecord {
	return stock.OverageRecord{
		ID: o.ID(),
		Source: stock.OverageSource{
			CountID: o.CountID(), BinID: o.BinID(), SKU: o.SKU(), OwnerRef: o.OwnerRef(), Quantity: o.Quantity(),
		},
		State: o.State(), DetectedAt: o.DetectedAt(), DecidedAt: o.DecidedAt(), Note: o.Note(),
		StockUnitID: o.StockUnitID(), Version: o.Version(),
	}
}

func (r *CountOverageRepo) Save(_ context.Context, o *stock.CountOverage) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := recordOf(o)
	if existing, ok := r.rows[rec.ID]; ok {
		if existing.Version != rec.Version {
			return usecases.ErrConcurrentModification
		}
		rec.Version++
	}
	r.rows[rec.ID] = rec
	return nil
}

func (r *CountOverageRepo) FindByID(_ context.Context, id string) (*stock.CountOverage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.rows[id]
	if !ok {
		return nil, nil
	}
	return stock.RehydrateCountOverage(rec), nil
}

func overageMatches(rec stock.OverageRecord, q stock.OverageQuery) bool {
	switch {
	case q.State != "" && rec.State != q.State:
		return false
	case q.BinID != "" && rec.Source.BinID != q.BinID:
		return false
	case q.After != nil && !overageAfter(rec, q.After):
		return false
	}
	return true
}

func overageAfter(rec stock.OverageRecord, pos *stock.OveragePageAfter) bool {
	return rec.DetectedAt.After(pos.DetectedAt) || (rec.DetectedAt.Equal(pos.DetectedAt) && rec.ID > pos.ID)
}

func (r *CountOverageRepo) List(_ context.Context, q stock.OverageQuery) ([]*stock.CountOverage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var recs []stock.OverageRecord
	for _, rec := range r.rows {
		if overageMatches(rec, q) {
			recs = append(recs, rec)
		}
	}
	sort.Slice(recs, func(i, j int) bool {
		if !recs[i].DetectedAt.Equal(recs[j].DetectedAt) {
			return recs[i].DetectedAt.Before(recs[j].DetectedAt)
		}
		return recs[i].ID < recs[j].ID
	})
	if q.Limit > 0 && len(recs) > q.Limit {
		recs = recs[:q.Limit]
	}
	out := make([]*stock.CountOverage, 0, len(recs))
	for _, rec := range recs {
		out = append(out, stock.RehydrateCountOverage(rec))
	}
	return out, nil
}

func (r *CountOverageRepo) NextID(context.Context) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	return fmt.Sprintf("co-%d", r.nextID), nil
}

func (r *CountOverageRepo) NextCountID(context.Context) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextCnt++
	return fmt.Sprintf("cc-%d", r.nextCnt), nil
}

var _ ports.CountOverageRepo = (*CountOverageRepo)(nil)
