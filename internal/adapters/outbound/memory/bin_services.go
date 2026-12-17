package memory

import (
	"context"
	"sync"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// BinServices is an in-memory ports.BinServiceLookup seeded by tests: the
// twin of the facility cache's out-of-service copy (ADR 0060).
type BinServices struct {
	mu  sync.RWMutex
	out map[shared.BinId]bool
}

func NewBinServices() *BinServices {
	return &BinServices{out: make(map[shared.BinId]bool)}
}

// SetOutOfService records whether bin is out of service.
func (b *BinServices) SetOutOfService(bin shared.BinId, out bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.out[bin] = out
}

func (b *BinServices) OutOfService(_ context.Context, bin shared.BinId) (bool, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.out[bin], nil
}

var _ ports.BinServiceLookup = (*BinServices)(nil)
