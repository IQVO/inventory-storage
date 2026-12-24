package memory

import (
	"context"
	"sync"

	"github.com/claudioed/inventory-storage/internal/application/ports"
)

// DemandGuard is the in-memory ports.DemandGuard: one lock per demandRef,
// held from Lock until the returned release runs (the in-memory
// configuration has no transaction to end the lock). A key's lock is
// dropped once nobody holds or waits for it.
type DemandGuard struct {
	mu    sync.Mutex
	locks map[string]*demandLock
}

// demandLock is a one-slot channel: holding the lock is having sent into
// it, so a waiter can also give up when its ctx ends.
type demandLock struct {
	slot  chan struct{}
	users int
}

var _ ports.DemandGuard = (*DemandGuard)(nil)

func NewDemandGuard() *DemandGuard {
	return &DemandGuard{locks: make(map[string]*demandLock)}
}

// Lock blocks until no other holder of demandRef remains, or returns
// ctx.Err() when ctx ends first (nothing is then held).
func (g *DemandGuard) Lock(ctx context.Context, demandRef string) (func(), error) {
	g.mu.Lock()
	l, ok := g.locks[demandRef]
	if !ok {
		l = &demandLock{slot: make(chan struct{}, 1)}
		g.locks[demandRef] = l
	}
	l.users++
	g.mu.Unlock()

	select {
	case l.slot <- struct{}{}:
	case <-ctx.Done():
		g.leave(demandRef, l)
		return nil, ctx.Err()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			<-l.slot
			g.leave(demandRef, l)
		})
	}, nil
}

func (g *DemandGuard) leave(demandRef string, l *demandLock) {
	g.mu.Lock()
	defer g.mu.Unlock()
	l.users--
	if l.users == 0 {
		delete(g.locks, demandRef)
	}
}
