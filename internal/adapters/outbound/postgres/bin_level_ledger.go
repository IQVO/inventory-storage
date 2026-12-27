package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// BinLevelLedger is the pgxpool-backed ports.BinLevelLedger (ADR 0040).
//
// Advance runs through querierFrom, so inside a UnitOfWork it joins the ledger
// change's transaction. The upsert on bin_sku_levels takes the (bin, sku) row
// lock and keeps it until that transaction commits or rolls back; the level
// SUM that follows is a fresh statement under READ COMMITTED, so it sees every
// change committed before the lock was granted plus the transaction's own
// writes. Concurrent changes of one (bin, sku) therefore produce events whose
// versions are 1..N in commit order, each carrying the level as of its own
// commit.
type BinLevelLedger struct {
	pool *pgxpool.Pool
}

// NewBinLevelLedger builds the ledger over pool.
func NewBinLevelLedger(pool *pgxpool.Pool) *BinLevelLedger {
	return &BinLevelLedger{pool: pool}
}

// Advance implements ports.BinLevelLedger.
func (l *BinLevelLedger) Advance(ctx context.Context, bin shared.BinId, sku shared.SKU, owner shared.OwnerRef) (shared.BinLevel, error) {
	q := querierFrom(ctx, l.pool)

	var level shared.BinLevel
	if err := q.QueryRow(ctx, `
		INSERT INTO bin_sku_levels (bin_id, sku, owner_ref, version) VALUES ($1, $2, $3, 1)
		ON CONFLICT (bin_id, sku, owner_ref) DO UPDATE SET version = bin_sku_levels.version + 1, updated_at = now()
		RETURNING version
	`, bin.String(), sku.String(), owner.String()).Scan(&level.Version); err != nil {
		return shared.BinLevel{}, fmt.Errorf("postgres: bump bin level version: %w", err)
	}

	var onHand, reserved int
	if err := q.QueryRow(ctx, `
		SELECT COALESCE(SUM(quantity), 0), COALESCE(SUM(reserved), 0)
		FROM stock_units
		WHERE bin_id = $1 AND sku = $2 AND COALESCE(owner_ref, '') = $6 AND state NOT IN ($3, $4, $5)
	`, bin.String(), sku.String(), string(stock.StateUnlocated), string(stock.StateRemoved), string(stock.StateHeld), owner.String()).Scan(&onHand, &reserved); err != nil {
		return shared.BinLevel{}, fmt.Errorf("postgres: read bin level: %w", err)
	}
	level.OnHand = shared.Quantity(onHand)
	level.Reserved = shared.Quantity(reserved)
	return level, nil
}

// BinVersion implements ports.BinLevelVersions.
func (l *BinLevelLedger) BinVersion(ctx context.Context, bin shared.BinId) (int64, error) {
	var v int64
	if err := querierFrom(ctx, l.pool).QueryRow(ctx,
		`SELECT COALESCE(SUM(version), 0)::BIGINT FROM bin_sku_levels WHERE bin_id = $1`, bin.String()).Scan(&v); err != nil {
		return 0, fmt.Errorf("postgres: read bin level version: %w", err)
	}
	return v, nil
}

var (
	_ ports.BinLevelLedger   = (*BinLevelLedger)(nil)
	_ ports.BinLevelVersions = (*BinLevelLedger)(nil)
)

// levelPairsPageQuery is one resync page: $1..$3 the excluded states, $4..$6
// the cursor pair, $7 the limit.
const levelPairsPageQuery = `
		SELECT bin_id, sku, owner FROM (
			(SELECT bin_id, sku, COALESCE(owner_ref, '') AS owner
			FROM stock_units
			WHERE state NOT IN ($1, $2, $3)
			  AND (bin_id, sku, COALESCE(owner_ref, '')) > ($4, $5, $6)
			GROUP BY bin_id, sku, COALESCE(owner_ref, '')
			HAVING SUM(quantity) > 0
			ORDER BY bin_id, sku, COALESCE(owner_ref, '')
			LIMIT $7)
			UNION
			(SELECT bin_id, sku, owner_ref FROM bin_sku_levels
			WHERE (bin_id, sku, owner_ref) > ($4, $5, $6)
			ORDER BY bin_id, sku, owner_ref
			LIMIT $7)
		) p
		ORDER BY bin_id, sku, owner
		LIMIT $7
`

// ListLevelPairsAfter implements ports.LevelPairs (ADR 0056): a keyset over
// the union of the stocked (bin, sku, owner) groups of stock_units (the SAME
// exclusions as Advance's level read, quantity sum above zero) and every pair
// that already has a version row in bin_sku_levels, so a pair that published
// a level and went to zero is re-emitted at 0. The row comparison against the
// cursor is on the distinct key, so a page never repeats or skips a pair.
//
// Both branches take the cursor and the limit themselves, so each is an index
// range scan from the cursor (idx_stock_units_level_pair on the expression
// key, the bin_sku_levels primary key) that stops after limit pairs; the
// first limit pairs of the union are among the first limit of each branch.
func (l *BinLevelLedger) ListLevelPairsAfter(ctx context.Context, after shared.BinLevelPair, limit int) ([]shared.BinLevelPair, error) {
	q := querierFrom(ctx, l.pool)
	rows, err := q.Query(ctx, levelPairsPageQuery, string(stock.StateUnlocated), string(stock.StateRemoved), string(stock.StateHeld),
		after.Bin.String(), after.SKU.String(), after.Owner.String(), limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: list level pairs: %w", err)
	}
	defer rows.Close()
	var pairs []shared.BinLevelPair
	for rows.Next() {
		var bin, sku, owner string
		if err := rows.Scan(&bin, &sku, &owner); err != nil {
			return nil, fmt.Errorf("postgres: scan level pair: %w", err)
		}
		pairs = append(pairs, shared.BinLevelPair{Bin: shared.BinId(bin), SKU: shared.SKU(sku), Owner: shared.OwnerRef(owner)})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: list level pairs: %w", err)
	}
	return pairs, nil
}

var _ ports.LevelPairs = (*BinLevelLedger)(nil)
