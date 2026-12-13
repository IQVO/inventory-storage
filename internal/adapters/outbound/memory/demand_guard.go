package memory

import (
	"context"
	"sync"

	"github.com/claudioed/inventory-storage/internal/application/ports"
)

// DemandGuard is the in-memory ports.DemandGuard: one mutex per demandRef,
// held from Lock until the returned release runs (the in-memory
// configuration has no transaction to end the lock). A key's mutex is
// dropped once nobody holds or waits for it.
type DemandGuard struct {
	mu    sync.Mutex
	locks map[string]*demandLock
}

type demandLock struct {
	mu    sync.Mutex
	users int
}

var _ ports.DemandGuard = (*DemandGuard)(nil)

func NewDemandGuard() *DemandGuard {
	return &DemandGuard{locks: make(map[string]*demandLock)}
}

// Lock blocks until no other holder of demandRef remains.
func (g *DemandGuard) Lock(_ context.Context, demandRef string) (func(), error) {
	g.mu.Lock()
	l, ok := g.locks[demandRef]
	if !ok {
		l = &demandLock{}
		g.locks[demandRef] = l
	}
	l.users++
	g.mu.Unlock()

	l.mu.Lock()
	var once sync.Once
	return func() { once.Do(func() { g.release(demandRef, l) }) }, nil
}

func (g *DemandGuard) release(demandRef string, l *demandLock) {
	l.mu.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	l.users--
	if l.users == 0 {
		delete(g.locks, demandRef)
	}
}
