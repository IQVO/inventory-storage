package memory

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// CountTaskRepo is an in-memory ports.CountTaskRepo. Bins is the location
// repository DueBins reads occupancy from.
type CountTaskRepo struct {
	Bins *LocationRepo

	mu      sync.Mutex
	rows    map[string]count.Record
	counted map[shared.BinId]time.Time
	nextID  int
}

func NewCountTaskRepo(bins *LocationRepo) *CountTaskRepo {
	return &CountTaskRepo{Bins: bins, rows: map[string]count.Record{}, counted: map[shared.BinId]time.Time{}}
}

func (r *CountTaskRepo) openOf(bin shared.BinId) (count.Record, bool) {
	for _, rec := range r.rows {
		if rec.BinID == bin && rec.State == count.StateOpen {
			return rec, true
		}
	}
	return count.Record{}, false
}

func (r *CountTaskRepo) Insert(_ context.Context, t *count.Task) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := t.Record()
	if _, open := r.openOf(rec.BinID); open {
		return false, nil
	}
	r.rows[rec.ID] = rec
	return true, nil
}

func (r *CountTaskRepo) Update(_ context.Context, t *count.Task) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := t.Record()
	if existing, ok := r.rows[rec.ID]; !ok || existing.Version != rec.Version {
		return usecases.ErrConcurrentModification
	}
	rec.Version++
	r.rows[rec.ID] = rec
	return nil
}

func (r *CountTaskRepo) FindByID(_ context.Context, id string) (*count.Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.rows[id]
	if !ok {
		return nil, nil
	}
	return count.Rehydrate(rec), nil
}

func (r *CountTaskRepo) FindOpenByBin(_ context.Context, bin shared.BinId) (*count.Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.openOf(bin)
	if !ok {
		return nil, nil
	}
	return count.Rehydrate(rec), nil
}

func taskMatches(rec count.Record, q count.Query) bool {
	if q.SiteID != "" && rec.SiteID != q.SiteID || q.BinID != "" && rec.BinID != q.BinID || q.State != "" && rec.State != q.State {
		return false
	}
	return q.After == nil || rec.RaisedAt.After(q.After.RaisedAt) || rec.RaisedAt.Equal(q.After.RaisedAt) && rec.ID > q.After.ID
}

func (r *CountTaskRepo) List(_ context.Context, q count.Query) ([]*count.Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*count.Task
	for _, rec := range r.rows {
		if taskMatches(rec, q) {
			out = append(out, count.Rehydrate(rec))
		}
	}
	slices.SortFunc(out, byRaised)
	if q.Limit > 0 {
		out = out[:min(len(out), q.Limit)]
	}
	return out, nil
}

// byRaised is the (raised_at, id) keyset order.
func byRaised(a, b *count.Task) int {
	x, y := a.Record(), b.Record()
	return cmp.Or(x.RaisedAt.Compare(y.RaisedAt), cmp.Compare(x.ID, y.ID))
}

func (r *CountTaskRepo) NextID(context.Context) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	return fmt.Sprintf("ct-%d", r.nextID), nil
}

func (r *CountTaskRepo) MarkCounted(_ context.Context, bin shared.BinId, at time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counted[bin] = at
	return nil
}

// recent reports whether bin has an OPEN task, or was tasked or counted after since.
func (r *CountTaskRepo) recent(bin shared.BinId, since time.Time) bool {
	if r.counted[bin].After(since) {
		return true
	}
	for _, rec := range r.rows {
		if rec.BinID == bin && (rec.State == count.StateOpen || rec.RaisedAt.After(since) || rec.ClosedAt.After(since)) {
			return true
		}
	}
	return false
}

func (r *CountTaskRepo) DueBins(_ context.Context, site shared.SiteID, since time.Time, limit int) ([]shared.BinId, error) {
	occupied := r.Bins.OccupiedAtSite(site)
	r.mu.Lock()
	defer r.mu.Unlock()
	slices.Sort(occupied)
	out := slices.DeleteFunc(occupied, func(b shared.BinId) bool { return r.recent(b, since) })
	return out[:min(len(out), limit)], nil
}

// CountPolicyRepo is an in-memory ports.CountPolicyRepo.
type CountPolicyRepo struct {
	mu   sync.Mutex
	rows map[shared.SiteID]count.Policy
}

func NewCountPolicyRepo() *CountPolicyRepo {
	return &CountPolicyRepo{rows: map[shared.SiteID]count.Policy{}}
}

func (r *CountPolicyRepo) Save(_ context.Context, p count.Policy) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rows[p.SiteID] = p
	return nil
}

func (r *CountPolicyRepo) Find(_ context.Context, site shared.SiteID) (count.Policy, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.rows[site]
	return p, ok, nil
}

func (r *CountPolicyRepo) ListCadence(context.Context) ([]count.Policy, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []count.Policy
	for _, p := range r.rows {
		if p.CadenceIntervalHours > 0 {
			out = append(out, p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SiteID < out[j].SiteID })
	return out, nil
}

var (
	_ ports.CountTaskRepo   = (*CountTaskRepo)(nil)
	_ ports.CountPolicyRepo = (*CountPolicyRepo)(nil)
)
