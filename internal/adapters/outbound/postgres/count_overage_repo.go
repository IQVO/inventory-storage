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
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// CountOverageRepo is the pgxpool-backed ports.CountOverageRepo over
// count_overages (ADR 0057). Every statement runs through querierFrom, so
// inside a UnitOfWork it joins the caller's transaction.
type CountOverageRepo struct {
	pool *pgxpool.Pool
}

func NewCountOverageRepo(pool *pgxpool.Pool) *CountOverageRepo { return &CountOverageRepo{pool: pool} }

const overageColumns = `o.id, o.count_id, o.bin_id, COALESCE(o.sku, ''), COALESCE(o.owner_ref, ''), o.quantity, o.state,
	COALESCE(o.note, ''), COALESCE(o.stock_unit_id, ''), o.detected_at, o.decided_at, o.version`

// Save inserts a new overage, or updates an existing one version-guarded (ADR
// 0019): the conflict action's WHERE only fires while the row still carries
// the version the overage was loaded at, so a concurrent decision leaves
// RowsAffected at 0 and the save fails with ErrConcurrentModification. Only
// the decision fields change on update; what the count found never does,
// except the sku, which an approval may fill in.
func (r *CountOverageRepo) Save(ctx context.Context, o *stock.CountOverage) error {
	var decidedAt *time.Time
	if !o.DecidedAt().IsZero() {
		d := o.DecidedAt().UTC()
		decidedAt = &d
	}
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO count_overages (id, count_id, bin_id, sku, owner_ref, quantity, state, note, stock_unit_id, detected_at, decided_at, version)
		VALUES ($1, $2, $3, NULLIF($4, ''), NULLIF($5, ''), $6, $7, NULLIF($8, ''), NULLIF($9, ''), $10, $11, $12)
		ON CONFLICT (id) DO UPDATE SET
			sku = EXCLUDED.sku, state = EXCLUDED.state, note = EXCLUDED.note, stock_unit_id = EXCLUDED.stock_unit_id,
			decided_at = EXCLUDED.decided_at, version = count_overages.version + 1, updated_at = now()
		WHERE count_overages.version = $12
	`, o.ID(), o.CountID(), o.BinID().String(), o.SKU().String(), o.OwnerRef().String(), o.Quantity().Int(), string(o.State()),
		o.Note(), o.StockUnitID(), o.DetectedAt().UTC(), decidedAt, o.Version())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return usecases.ErrConcurrentModification
	}
	return nil
}

func (r *CountOverageRepo) FindByID(ctx context.Context, id string) (*stock.CountOverage, error) {
	row := querierFrom(ctx, r.pool).QueryRow(ctx, `SELECT `+overageColumns+` FROM count_overages o WHERE o.id = $1`, id)
	o, err := scanOverage(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return o, err
}

// List returns the overages matching q in (detected_at, id) order.
func (r *CountOverageRepo) List(ctx context.Context, q stock.OverageQuery) ([]*stock.CountOverage, error) {
	var where []string
	var args []any
	add := func(cond string, v any) {
		args = append(args, v)
		where = append(where, strings.ReplaceAll(cond, "?", "$"+strconv.Itoa(len(args))))
	}
	if q.State != "" {
		add("o.state = ?", string(q.State))
	}
	if q.BinID != "" {
		add("o.bin_id = ?", q.BinID.String())
	}
	if q.After != nil {
		args = append(args, q.After.DetectedAt.UTC(), q.After.ID)
		where = append(where, fmt.Sprintf("(o.detected_at, o.id) > ($%d, $%d)", len(args)-1, len(args)))
	}
	sql := `SELECT ` + overageColumns + ` FROM count_overages o`
	if len(where) > 0 {
		sql += ` WHERE ` + strings.Join(where, " AND ")
	}
	sql += ` ORDER BY o.detected_at, o.id`
	if q.Limit > 0 {
		args = append(args, q.Limit)
		sql += " LIMIT $" + strconv.Itoa(len(args))
	}
	rows, err := querierFrom(ctx, r.pool).Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*stock.CountOverage
	for rows.Next() {
		o, err := scanOverage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

func (r *CountOverageRepo) NextID(context.Context) (string, error) {
	return "co-" + uuid.NewString(), nil
}

func (r *CountOverageRepo) NextCountID(context.Context) (string, error) {
	return "cc-" + uuid.NewString(), nil
}

// scanOverage rebuilds a CountOverage, failing on a row that violates a domain
// invariant instead of embedding a zero value (see rehydrate.go).
func scanOverage(row rowScanner) (*stock.CountOverage, error) {
	var (
		id, countID, binStr, skuStr, owner, state, note, unitID string
		quantity, version                                       int
		detectedAt                                              time.Time
		decidedAt                                               *time.Time
	)
	if err := row.Scan(&id, &countID, &binStr, &skuStr, &owner, &quantity, &state, &note, &unitID, &detectedAt, &decidedAt, &version); err != nil {
		return nil, err
	}
	bin, err := rehydrateBinID(binStr)
	if err != nil {
		return nil, fmt.Errorf("count overage %q: %w", id, err)
	}
	qty, err := rehydrateQuantity("quantity", quantity)
	if err != nil {
		return nil, fmt.Errorf("count overage %q: %w", id, err)
	}
	var sku shared.SKU
	if skuStr != "" {
		if sku, err = rehydrateSKU(skuStr); err != nil {
			return nil, fmt.Errorf("count overage %q: %w", id, err)
		}
	}
	rec := stock.OverageRecord{
		ID: id, State: stock.OverageState(state), DetectedAt: detectedAt.UTC(), Note: note, StockUnitID: unitID, Version: version,
		Source: stock.OverageSource{CountID: countID, BinID: bin, SKU: sku, OwnerRef: shared.OwnerRef(owner), Quantity: qty},
	}
	if decidedAt != nil {
		rec.DecidedAt = decidedAt.UTC()
	}
	return stock.RehydrateCountOverage(rec), nil
}

var _ ports.CountOverageRepo = (*CountOverageRepo)(nil)
