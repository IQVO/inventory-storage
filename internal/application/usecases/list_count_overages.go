package usecases

import (
	"context"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// ListCountOverages reads the surplus cycle counts found (ADR 0057), oldest
// first. It is a pure read: it never changes an overage, and an overage never
// appears in any usable-quantity read.
type ListCountOverages struct {
	Overages ports.CountOverageRepo
}

// Execute returns the overages matching q.
func (uc *ListCountOverages) Execute(ctx context.Context, q stock.OverageQuery) ([]*stock.CountOverage, error) {
	return uc.Overages.List(ctx, q)
}

// Get returns one overage, OPEN or already decided, or ErrCountOverageNotFound.
func (uc *ListCountOverages) Get(ctx context.Context, id string) (*stock.CountOverage, error) {
	o, err := uc.Overages.FindByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if o == nil {
		return nil, ErrCountOverageNotFound
	}
	return o, nil
}
