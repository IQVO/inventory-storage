package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// CountTaskRepo is the pgxpool-backed ports.CountTaskRepo (ADR 0063). Every
// statement runs through querierFrom, so inside a UnitOfWork it joins the
// caller's transaction.
type CountTaskRepo struct{ pool *pgxpool.Pool }

func NewCountTaskRepo(pool *pgxpool.Pool) *CountTaskRepo { return &CountTaskRepo{pool: pool} }

const countTaskColumns = `id, site_id, bin_id, COALESCE(sku, ''), reason, due_at, blind, state, COALESCE(outcome, ''), raised_at, closed_at, version, level_version`

// Insert relies on the partial unique index on the OPEN bin: a second trigger,
// concurrent ones included, inserts nothing.
func (r *CountTaskRepo) Insert(ctx context.Context, t *count.Task) (bool, error) {
	rec := t.Record()
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO count_tasks (id, site_id, bin_id, sku, reason, due_at, blind, state, raised_at, version, level_version)
		VALUES ($1, $2, $3, NULLIF($4, ''), $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (bin_id) WHERE state = 'OPEN' DO NOTHING
	`, rec.ID, rec.SiteID.String(), rec.BinID.String(), rec.SKU.String(), string(rec.Reason), rec.DueAt.UTC(), rec.Blind,
		string(rec.State), rec.RaisedAt.UTC(), rec.Version, rec.LevelVersion)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (r *CountTaskRepo) Update(ctx context.Context, t *count.Task) error {
	rec := t.Record()
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		UPDATE count_tasks SET state = $2, outcome = NULLIF($3, ''), closed_at = $4, version = version + 1
		WHERE id = $1 AND version = $5
	`, rec.ID, string(rec.State), string(rec.Outcome), rec.ClosedAt.UTC(), rec.Version)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return usecases.ErrConcurrentModification
	}
	return nil
}

func (r *CountTaskRepo) one(ctx context.Context, where string, arg string) (*count.Task, error) {
	row := querierFrom(ctx, r.pool).QueryRow(ctx, `SELECT `+countTaskColumns+` FROM count_tasks WHERE `+where, arg)
	t, err := scanCountTask(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return t, err
}

func (r *CountTaskRepo) FindByID(ctx context.Context, id string) (*count.Task, error) {
	return r.one(ctx, `id = $1`, id)
}

func (r *CountTaskRepo) FindOpenByBin(ctx context.Context, bin shared.BinId) (*count.Task, error) {
	return r.one(ctx, `bin_id = $1 AND state = 'OPEN'`, bin.String())
}

func countTaskQuery(q count.Query) (string, []any) {
	var where []string
	var args []any
	add := func(column, v string) {
		if v != "" {
			args = append(args, v)
			where = append(where, column+" = $"+strconv.Itoa(len(args)))
		}
	}
	add("site_id", q.SiteID.String())
	add("bin_id", q.BinID.String())
	add("state", string(q.State))
	if q.After != nil {
		args = append(args, q.After.RaisedAt.UTC(), q.After.ID)
		where = append(where, fmt.Sprintf("(raised_at, id) > ($%d, $%d)", len(args)-1, len(args)))
	}
	sql := `SELECT ` + countTaskColumns + ` FROM count_tasks`
	if len(where) > 0 {
		sql += ` WHERE ` + strings.Join(where, " AND ")
	}
	sql += ` ORDER BY raised_at, id`
	if q.Limit > 0 {
		args = append(args, q.Limit)
		sql += " LIMIT $" + strconv.Itoa(len(args))
	}
	return sql, args
}

func (r *CountTaskRepo) List(ctx context.Context, q count.Query) ([]*count.Task, error) {
	sql, args := countTaskQuery(q)
	rows, err := querierFrom(ctx, r.pool).Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*count.Task
	for rows.Next() {
		t, err := scanCountTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (r *CountTaskRepo) NextID(context.Context) (string, error) {
	return "ct-" + uuid.NewString(), nil
}

func (r *CountTaskRepo) MarkCounted(ctx context.Context, bin shared.BinId, at time.Time) error {
	_, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO count_bin_history (bin_id, counted_at) VALUES ($1, $2)
		ON CONFLICT (bin_id) DO UPDATE SET counted_at = EXCLUDED.counted_at
	`, bin.String(), at.UTC())
	return err
}

// DueBins applies Bin.EffectiveSite in SQL: the recorded custody, else the
// first segment of a seven-segment LocationCode (ADR 0039).
func (r *CountTaskRepo) DueBins(ctx context.Context, site shared.SiteID, since time.Time, limit int) ([]shared.BinId, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT b.id FROM bins b
		WHERE b.occupied > 0
		  AND COALESCE(b.site_id, CASE WHEN b.id ~ '^[^-]+(-[^-]+){6}$' THEN split_part(b.id, '-', 1) END) = $1
		  AND NOT EXISTS (SELECT 1 FROM count_bin_history h WHERE h.bin_id = b.id AND h.counted_at > $2)
		  AND NOT EXISTS (SELECT 1 FROM count_tasks t WHERE t.bin_id = b.id
		        AND (t.state = 'OPEN' OR t.raised_at > $2 OR t.closed_at > $2))
		ORDER BY b.id
		LIMIT $3
	`, site.String(), since.UTC(), limit)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	out := make([]shared.BinId, 0, len(ids))
	for _, id := range ids {
		bin, err := rehydrateBinID(id)
		if err != nil {
			return nil, err
		}
		out = append(out, bin)
	}
	return out, nil
}

func scanCountTask(row rowScanner) (*count.Task, error) {
	var (
		rec                               count.Record
		site, bin, sku, reason, state, oc string
		closedAt                          *time.Time
	)
	err := row.Scan(&rec.ID, &site, &bin, &sku, &reason, &rec.DueAt, &rec.Blind, &state, &oc, &rec.RaisedAt, &closedAt, &rec.Version, &rec.LevelVersion)
	if err != nil {
		return nil, err
	}
	if rec.BinID, err = rehydrateBinID(bin); err != nil {
		return nil, fmt.Errorf("count task %q: %w", rec.ID, err)
	}
	if sku != "" {
		if rec.SKU, err = rehydrateSKU(sku); err != nil {
			return nil, fmt.Errorf("count task %q: %w", rec.ID, err)
		}
	}
	rec.SiteID, rec.Reason, rec.State, rec.Outcome = shared.SiteID(site), count.Reason(reason), count.State(state), count.Outcome(oc)
	rec.DueAt, rec.RaisedAt = rec.DueAt.UTC(), rec.RaisedAt.UTC()
	if closedAt != nil {
		rec.ClosedAt = closedAt.UTC()
	}
	return count.Rehydrate(rec), nil
}

// CountPolicyRepo is the pgxpool-backed ports.CountPolicyRepo.
type CountPolicyRepo struct{ pool *pgxpool.Pool }

func NewCountPolicyRepo(pool *pgxpool.Pool) *CountPolicyRepo { return &CountPolicyRepo{pool: pool} }

const countPolicyColumns = `site_id, low_after_pick_threshold, overage_recount, observation_recount, cadence_interval_hours, due_within_minutes, blind, short_pick_recount`

func (r *CountPolicyRepo) Save(ctx context.Context, p count.Policy) error {
	_, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO count_policies (`+countPolicyColumns+`) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (site_id) DO UPDATE SET
			low_after_pick_threshold = EXCLUDED.low_after_pick_threshold, overage_recount = EXCLUDED.overage_recount,
			observation_recount = EXCLUDED.observation_recount, cadence_interval_hours = EXCLUDED.cadence_interval_hours,
			due_within_minutes = EXCLUDED.due_within_minutes, blind = EXCLUDED.blind,
			short_pick_recount = EXCLUDED.short_pick_recount, updated_at = now()
	`, p.SiteID.String(), p.LowAfterPickThreshold, p.OverageRecount, p.ObservationRecount, p.CadenceIntervalHours, p.DueWithinMinutes, p.Blind, p.ShortPickRecount)
	return err
}

func scanCountPolicy(row rowScanner) (count.Policy, error) {
	var p count.Policy
	var site string
	err := row.Scan(&site, &p.LowAfterPickThreshold, &p.OverageRecount, &p.ObservationRecount, &p.CadenceIntervalHours, &p.DueWithinMinutes, &p.Blind, &p.ShortPickRecount)
	p.SiteID = shared.SiteID(site)
	return p, err
}

func (r *CountPolicyRepo) Find(ctx context.Context, site shared.SiteID) (count.Policy, bool, error) {
	row := querierFrom(ctx, r.pool).QueryRow(ctx, `SELECT `+countPolicyColumns+` FROM count_policies WHERE site_id = $1`, site.String())
	p, err := scanCountPolicy(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return count.Policy{}, false, nil
	}
	return p, err == nil, err
}

func (r *CountPolicyRepo) ListCadence(ctx context.Context) ([]count.Policy, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `SELECT `+countPolicyColumns+` FROM count_policies WHERE cadence_interval_hours > 0 ORDER BY site_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []count.Policy
	for rows.Next() {
		p, err := scanCountPolicy(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

var (
	_ ports.CountTaskRepo   = (*CountTaskRepo)(nil)
	_ ports.CountPolicyRepo = (*CountPolicyRepo)(nil)
)
