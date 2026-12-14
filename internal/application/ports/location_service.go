package ports

import (
	"context"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// BinServiceLookup answers whether facility-layout has taken a bin out of
// service for a while (a damaged beam, a spill being cleaned), from the
// event-fed local copy (ADR 0013, ADR 0060). It answers false for a bin it
// has not seen; it never performs I/O.
type BinServiceLookup interface {
	OutOfService(ctx context.Context, bin shared.BinId) (bool, error)
}
