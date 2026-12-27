package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// StockRepo is a pgxpool-backed implementation of ports.StockRepo.
type StockRepo struct {
	pool *pgxpool.Pool
}

func NewStockRepo(pool *pgxpool.Pool) *StockRepo {
	return &StockRepo{pool: pool}
}

// Save is version-guarded (ADR 0019, optimistic concurrency): the
// conflict-action's own WHERE clause only fires the UPDATE branch when
// the row's CURRENT version still matches what unit was loaded at. If
// another writer already saved a newer version of this same row, the
// WHERE fails to match, the UPDATE branch does not run, and
// RowsAffected() is 0 — verified against a real Postgres (pgx correctly
// reports 0 in that case, not a false "success"), so this single
// statement form is used instead of an explicit INSERT/UPDATE branch
// pair. A brand-new id (no existing row) always takes the INSERT path
// regardless of the WHERE clause, so first-ever Save of an aggregate
// (version=1) is unaffected.
//
// Save does NOT use RETURNING and does NOT advance unit's in-memory
// version: after a successful Save the aggregate still carries the
// version it was loaded at, so it must be re-loaded (FindByID) before a
// second Save in the same flow (ADR 0019 §"Save and the in-memory version").
func (r *StockRepo) Save(ctx context.Context, unit *stock.StockUnit) error {
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO stock_units (id, sku, bin_id, quantity, reserved, state, site_id, version, owner_ref, pack_state, container_lpn, lot, expires_on)
		VALUES ($1, $2, $3, $4, $5, $6, NULLIF($7, ''), $8, NULLIF($10, ''), NULLIF($11, ''), NULLIF($12, ''), NULLIF($13, ''), NULLIF($14, '')::date)
		ON CONFLICT (id) DO UPDATE SET
			sku = EXCLUDED.sku, bin_id = EXCLUDED.bin_id,
			quantity = EXCLUDED.quantity, reserved = EXCLUDED.reserved, state = EXCLUDED.state,
			site_id = COALESCE(EXCLUDED.site_id, stock_units.site_id),
			lot = EXCLUDED.lot, expires_on = EXCLUDED.expires_on,
			version = stock_units.version + 1
		WHERE stock_units.version = $9
	`, unit.ID(), unit.SKU().String(), unit.BinID().String(), unit.Quantity().Int(), unit.Reserved().Int(), string(unit.State()), unit.SiteID().String(), unit.Version(), unit.Version(),
		unit.OwnerRef().String(), packStateColumn(unit), unit.ContainerLPN(), unit.LotDate().Lot(), unit.LotDate().ExpiresOn())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return usecases.ErrConcurrentModification
	}
	return nil
}

func (r *StockRepo) FindByID(ctx context.Context, id string) (*stock.StockUnit, error) {
	row := querierFrom(ctx, r.pool).QueryRow(ctx, `SELECT `+stockUnitColumns+` FROM stock_units WHERE id = $1`, id)
	unit, err := scanStockUnit(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return unit, err
}

func (r *StockRepo) FindBySKU(ctx context.Context, sku shared.SKU) ([]*stock.StockUnit, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `SELECT `+stockUnitColumns+` FROM stock_units WHERE sku = $1`, sku.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanStockUnits(rows)
}

func (r *StockRepo) FindByBin(ctx context.Context, binID shared.BinId) ([]*stock.StockUnit, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `SELECT `+stockUnitColumns+` FROM stock_units WHERE bin_id = $1`, binID.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanStockUnits(rows)
}

// FindBySKUAtSite returns sku's stock units whose recorded site custody is
// originSiteID. Legacy site-less rows (site_id NULL) are deliberately
// excluded: a transfer must never draw from a unit whose site is not a
// validated fact (see ports.StockRepo.FindBySKUAtSite).
func (r *StockRepo) FindBySKUAtSite(ctx context.Context, sku shared.SKU, originSiteID shared.SiteID) ([]*stock.StockUnit, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT `+stockUnitColumns+`
		FROM stock_units
		WHERE sku = $1 AND site_id = $2
	`, sku.String(), originSiteID.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanStockUnits(rows)
}

func (r *StockRepo) NextID(_ context.Context) (string, error) {
	return "su-" + uuid.NewString(), nil
}

// stockUnitColumns is the SELECT list scanStockUnit reads.
const stockUnitColumns = `id, sku, bin_id, quantity, reserved, state, site_id, version, owner_ref, pack_state, container_lpn, lot, expires_on`

// packStateColumn stores LOOSE as NULL (the pre-container meaning) and a
// sealed case as SEALED_CASE.
func packStateColumn(unit *stock.StockUnit) string {
	if unit.PackState() == stock.PackSealedCase {
		return string(stock.PackSealedCase)
	}
	return ""
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanStockUnit(row rowScanner) (*stock.StockUnit, error) {
	var id, skuStr, binStr, state string
	var quantity, reserved, version int
	var siteID, owner, pack, container, lot *string
	var expiresOn *time.Time
	if err := row.Scan(&id, &skuStr, &binStr, &quantity, &reserved, &state, &siteID, &version, &owner, &pack, &container, &lot, &expiresOn); err != nil {
		return nil, err
	}
	sku, err := rehydrateSKU(skuStr)
	if err != nil {
		return nil, fmt.Errorf("stock unit %q: %w", id, err)
	}
	binID, err := rehydrateBinID(binStr)
	if err != nil {
		return nil, fmt.Errorf("stock unit %q: %w", id, err)
	}
	qty, err := rehydrateQuantity("quantity", quantity)
	if err != nil {
		return nil, fmt.Errorf("stock unit %q: %w", id, err)
	}
	res, err := rehydrateQuantity("reserved", reserved)
	if err != nil {
		return nil, fmt.Errorf("stock unit %q: %w", id, err)
	}
	lotDate, err := rehydrateLotDate(lot, expiresOn)
	if err != nil {
		return nil, fmt.Errorf("stock unit %q: %w", id, err)
	}
	if siteID != nil {
		// Site custody recorded: hydrate it as a validated fact.
		site, err := shared.NewSiteID(*siteID)
		if err != nil {
			return nil, fmt.Errorf("stock unit %q: %w", id, err)
		}
		return withContainer(withOwnership(stock.RehydrateStockUnitAtSite(id, sku, binID, qty, res, stock.State(state), site, version), owner, pack), container).WithLotDate(lotDate), nil
	}
	// Legacy site-less row: no custody fact, never transfer-allocatable.
	return withContainer(withOwnership(stock.RehydrateStockUnit(id, sku, binID, qty, res, stock.State(state), version), owner, pack), container).WithLotDate(lotDate), nil
}

// withOwnership applies the nullable owner_ref / pack_state columns: NULL is
// fleet-owned and LOOSE.
func withOwnership(unit *stock.StockUnit, owner, pack *string) *stock.StockUnit {
	var o shared.OwnerRef
	if owner != nil {
		o = shared.OwnerRef(*owner)
	}
	p := stock.PackLoose
	if pack != nil {
		p = stock.ParsePackState(*pack)
	}
	return unit.WithOwnership(o, p)
}

func withContainer(unit *stock.StockUnit, lpn *string) *stock.StockUnit {
	if lpn == nil {
		return unit
	}
	return unit.WithContainer(*lpn)
}

// FindByContainer implements ports.ContainerStock (ADR 0054).
func (r *StockRepo) FindByContainer(ctx context.Context, lpn string) ([]*stock.StockUnit, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `SELECT `+stockUnitColumns+` FROM stock_units WHERE container_lpn = $1 ORDER BY id`, lpn)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanStockUnits(rows)
}

func scanStockUnits(rows pgx.Rows) ([]*stock.StockUnit, error) {
	var units []*stock.StockUnit
	for rows.Next() {
		unit, err := scanStockUnit(rows)
		if err != nil {
			return nil, err
		}
		units = append(units, unit)
	}
	return units, rows.Err()
}
