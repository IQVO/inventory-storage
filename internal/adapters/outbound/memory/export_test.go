package memory

// Keys reports how many demandRefs hold a lock entry (held or waited for);
// test-only.
func (g *DemandGuard) Keys() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.locks)
}
