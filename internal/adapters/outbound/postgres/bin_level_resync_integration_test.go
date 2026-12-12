//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	outboundkafka "github.com/claudioed/inventory-storage/internal/adapters/outbound/kafka"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// ADR 0056 against a real Postgres: the resync lists the stocked pairs and the
// pairs that have published a level in
// keyset order and re-emits each through the ordinary emitter, so its
// versions interleave with live changes without a gap or a step back.

func insertUnit(t *testing.T, pool *pgxpool.Pool, id, sku string, bin shared.BinId, qty int, state, owner string) {
	t.Helper()
	var ownerRef any
	if owner != "" {
		ownerRef = owner
	}
	if _, err := pool.Exec(context.Background(),
		`INSERT INTO stock_units (id, sku, bin_id, quantity, reserved, state, owner_ref) VALUES ($1, $2, $3, $4, 0, $5, $6)`,
		id, sku, bin.String(), qty, state, ownerRef); err != nil {
		t.Fatalf("insert unit %s: %v", id, err)
	}
}

func resyncUseCase(pool *pgxpool.Pool, batch int) *usecases.ResyncBinLevels {
	return &usecases.ResyncBinLevels{
		Pairs:      postgres.NewBinLevelLedger(pool),
		Locations:  postgres.NewLocationRepo(pool),
		Levels:     levelEmitter(pool, outboundkafka.NewPublisher(nil, nil)),
		UnitOfWork: postgres.NewUnitOfWork(pool),
		BatchSize:  batch,
	}
}

func TestBinLevelLedger_ListLevelPairsAfterIsAKeysetOverStockedPairs(t *testing.T) {
	pool := outboxDB(t)
	seedRelocationWorld(t, pool) // pgRelFrom: 10 x SKU-REL, fleet-owned
	insertUnit(t, pool, "su-own", "SKU-REL", pgRelFrom, 4, "AVAILABLE", "seller-1")
	insertUnit(t, pool, "su-b", "SKU-B", pgRelTo, 2, "AVAILABLE", "")
	insertUnit(t, pool, "su-gone", "SKU-GONE", pgRelTo, 0, "REMOVED", "")
	insertUnit(t, pool, "su-unl", "SKU-UNL", pgRelTo, 3, "UNLOCATED", "")
	insertUnit(t, pool, "su-held", "SKU-HELD", pgRelTo, 3, "HELD", "")
	insertUnit(t, pool, "su-zero", "SKU-ZERO", pgRelTo2, 0, "AVAILABLE", "")
	ledger := postgres.NewBinLevelLedger(pool)
	ctx := context.Background()

	first, err := ledger.ListLevelPairsAfter(ctx, shared.BinLevelPair{}, 2)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	want := []shared.BinLevelPair{
		{Bin: pgRelFrom, SKU: "SKU-REL"},
		{Bin: pgRelFrom, SKU: "SKU-REL", Owner: "seller-1"},
	}
	if len(first) != 2 || first[0] != want[0] || first[1] != want[1] {
		t.Fatalf("first page = %+v, want %+v", first, want)
	}
	rest, err := ledger.ListLevelPairsAfter(ctx, first[1], 2)
	if err != nil {
		t.Fatalf("list after: %v", err)
	}
	if len(rest) != 1 || rest[0] != (shared.BinLevelPair{Bin: pgRelTo, SKU: "SKU-B"}) {
		t.Fatalf("second page = %+v, want only %s/SKU-B (zero, removed, unlocated and held pairs are not stocked)", rest, pgRelTo)
	}
}

func TestResyncBinLevels_EnqueuesOneResyncPerPairAndAdvancesTheVersion(t *testing.T) {
	pool := outboxDB(t)
	seedRelocationWorld(t, pool)
	insertUnit(t, pool, "su-own", "SKU-REL", pgRelFrom, 4, "AVAILABLE", "seller-1")
	insertUnit(t, pool, "su-b", "SKU-B", pgRelTo, 2, "AVAILABLE", "")
	ctx := context.Background()

	res, err := resyncUseCase(pool, 2).Execute(ctx, usecases.ResyncBinLevelsCommand{})
	if err != nil {
		t.Fatalf("resync: %v", err)
	}
	if res.Emitted != 3 || res.Batches != 2 {
		t.Fatalf("result = %+v, want 3 emitted in 2 batches", res)
	}
	if _, err := resyncUseCase(pool, 2).Execute(ctx, usecases.ResyncBinLevelsCommand{Site: "WH1"}); err != nil {
		t.Fatalf("second resync: %v", err)
	}
	rows := levelRows(t, pool)
	if len(rows) != 6 {
		t.Fatalf("level events = %d, want 6 (3 pairs x 2 runs)", len(rows))
	}
	for i, r := range rows {
		wantVersion := int64(1 + i/3)
		if r.Data.Reason != "RESYNC" || r.Data.Version != wantVersion || r.Data.SiteCode != "WH1" {
			t.Fatalf("event %d = %+v, want RESYNC version %d at WH1", i, r.Data, wantVersion)
		}
	}
	if rows[0].Data.OnHand != 10 || rows[1].Data.OnHand != 4 || rows[2].Data.OnHand != 2 || rows[2].Key != pgRelTo.String()+":SKU-B" {
		t.Fatalf("first run = %+v, want on_hand 10, 4, 2 keyed <bin>:<sku>", rows[:3])
	}
	if v, _ := levelVersion(t, pool, pgRelTo, "SKU-B"); v != 2 {
		t.Fatalf("persisted version = %d, want 2", v)
	}
}

// A resync running while picks change the same pair: every version is used
// once, in the order the outbox rows were written, the counter ends at the
// number of events, and each event carries the level read after its bump, so
// a higher version never carries an older (larger) on_hand.
func TestResyncBinLevels_ConcurrentLiveChangesKeepVersionsMonotonic(t *testing.T) {
	const live = 10 // the seeded unit holds 10: each live writer picks one
	pool := outboxDB(t)
	seedRelocationWorld(t, pool)
	em := levelEmitter(pool, outboundkafka.NewPublisher(nil, nil))
	uow := postgres.NewUnitOfWork(pool)
	units := postgres.NewStockRepo(pool)
	pickOne := func(ctx context.Context) error {
		u, err := units.FindByID(ctx, "su-rel-src")
		if err != nil {
			return err
		}
		picked := stock.RehydrateStockUnit(u.ID(), u.SKU(), u.BinID(), shared.Quantity(u.Quantity().Int()-1), u.Reserved(), u.State(), u.Version())
		if err := units.Save(ctx, picked); err != nil {
			return err
		}
		return em.Track(ctx, shared.BinLevelPick, pgRelFrom, "SKU-REL")
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, live+1)
	for i := 0; i < live; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			for { // optimistic stock lock: retry the pick on a lost race
				errs[i] = em.Atomically(context.Background(), uow, pickOne)
				if !errors.Is(errs[i], usecases.ErrConcurrentModification) {
					return
				}
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		_, errs[live] = resyncUseCase(pool, 1).Execute(context.Background(), usecases.ResyncBinLevelsCommand{})
	}()
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("writer %d: %v", i, err)
		}
	}

	rows := levelRows(t, pool) // ORDER BY outbox id = write order
	if len(rows) != live+1 {
		t.Fatalf("events = %d, want %d", len(rows), live+1)
	}
	resyncs, picked := 0, 0
	prev := live
	for i, r := range rows {
		if r.Data.Version != int64(i+1) {
			t.Fatalf("event %d has version %d: versions must rise 1..%d in outbox order", i, r.Data.Version, live+1)
		}
		if r.Data.OnHand > prev {
			t.Fatalf("event %d (version %d) carries on_hand %d above the previous %d: a higher version must never carry an older level", i, r.Data.Version, r.Data.OnHand, prev)
		}
		prev = r.Data.OnHand
		if r.Data.Reason == "RESYNC" {
			resyncs++
			continue
		}
		picked++
		if r.Data.OnHand != live-picked {
			t.Fatalf("live event %d carries on_hand %d, want %d (the level after %d picks)", i, r.Data.OnHand, live-picked, picked)
		}
	}
	if resyncs != 1 {
		t.Fatalf("RESYNC events = %d, want 1", resyncs)
	}
	var final int
	if err := pool.QueryRow(context.Background(), `SELECT COALESCE(SUM(quantity), 0) FROM stock_units WHERE bin_id = $1 AND sku = 'SKU-REL'`, pgRelFrom.String()).Scan(&final); err != nil {
		t.Fatalf("final sum: %v", err)
	}
	if last := rows[len(rows)-1].Data.OnHand; last != final {
		t.Fatalf("last event carries on_hand %d, want the final level %d", last, final)
	}
}

// A pair that published a level and then went to zero is re-emitted at 0 at
// the next version; a pair that never published and holds nothing is not.
func TestResyncBinLevels_ReEmitsAPairThatWentToZeroAtZero(t *testing.T) {
	pool := outboxDB(t)
	seedRelocationWorld(t, pool) // pgRelFrom: 10 x SKU-REL
	insertUnit(t, pool, "su-never", "SKU-NEVER", pgRelTo, 0, "AVAILABLE", "")
	ctx := context.Background()
	em := levelEmitter(pool, outboundkafka.NewPublisher(nil, nil))
	if err := em.Atomically(ctx, postgres.NewUnitOfWork(pool), func(ctx context.Context) error {
		return em.Track(ctx, shared.BinLevelPick, pgRelFrom, "SKU-REL")
	}); err != nil {
		t.Fatalf("live pick: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE stock_units SET quantity = 0 WHERE bin_id = $1 AND sku = 'SKU-REL'`, pgRelFrom.String()); err != nil {
		t.Fatalf("empty the pair: %v", err)
	}
	res, err := resyncUseCase(pool, 500).Execute(ctx, usecases.ResyncBinLevelsCommand{})
	if err != nil {
		t.Fatalf("resync: %v", err)
	}
	rows := levelRows(t, pool)
	if res.Emitted != 1 || len(rows) != 2 {
		t.Fatalf("result = %+v, rows = %+v; want one RESYNC after the live PICK", res, rows)
	}
	if r := rows[1]; r.Data.Reason != "RESYNC" || r.Data.OnHand != 0 || r.Data.Version != rows[0].Data.Version+1 || r.Key != pgRelFrom.String()+":SKU-REL" {
		t.Fatalf("resync row = %+v; want RESYNC on_hand 0 at version %d", r, rows[0].Data.Version+1)
	}
}

// The stock_units branch of a resync page can start at the cursor through
// idx_stock_units_level_pair instead of aggregating the whole table.
func TestBinLevelLedger_ResyncPageCanUseTheLevelPairIndex(t *testing.T) {
	pool := outboxDB(t)
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL enable_seqscan = off`); err != nil {
		t.Fatalf("set: %v", err)
	}
	rows, err := tx.Query(ctx, `EXPLAIN SELECT bin_id, sku, COALESCE(owner_ref, '') FROM stock_units
		WHERE state NOT IN ('UNLOCATED', 'REMOVED', 'HELD') AND (bin_id, sku, COALESCE(owner_ref, '')) > ('A', 'B', '')
		GROUP BY bin_id, sku, COALESCE(owner_ref, '') HAVING SUM(quantity) > 0
		ORDER BY bin_id, sku, COALESCE(owner_ref, '') LIMIT 500`)
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	defer rows.Close()
	var plan string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan: %v", err)
		}
		plan += line + "\n"
	}
	if !strings.Contains(plan, "idx_stock_units_level_pair") || !strings.Contains(plan, "Index Cond") {
		t.Fatalf("the page does not range-scan idx_stock_units_level_pair from the cursor:\n%s", plan)
	}
}

// The level is read AFTER the version bump (ADR 0040): a live change holds the
// bin_sku_levels row lock with an uncommitted pick; the resync must wait for it
// and carry the post-pick level, never the pre-pick one at a higher version.
func TestResyncBinLevels_WaitsOnALiveLevelChangeAndCarriesItsCommittedLevel(t *testing.T) {
	pool := outboxDB(t)
	seedRelocationWorld(t, pool) // pgRelFrom: 10 x SKU-REL
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE stock_units SET quantity = 9 WHERE bin_id = $1 AND sku = 'SKU-REL'`, pgRelFrom.String()); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO bin_sku_levels (bin_id, sku, owner_ref, version) VALUES ($1, 'SKU-REL', '', 1)
		ON CONFLICT (bin_id, sku, owner_ref) DO UPDATE SET version = bin_sku_levels.version + 1`, pgRelFrom.String()); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := resyncUseCase(pool, 500).Execute(ctx, usecases.ResyncBinLevelsCommand{})
		done <- err
	}()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var waiting int
		_ = pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()`).Scan(&waiting)
		if waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("resync never blocked on the live change's row lock")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("resync: %v", err)
	}
	rows := levelRows(t, pool)
	if len(rows) != 1 || rows[0].Data.Reason != "RESYNC" || rows[0].Data.Version != 2 || rows[0].Data.OnHand != 9 {
		t.Fatalf("rows = %+v; want one RESYNC at version 2 carrying on_hand 9 (the committed pick)", rows)
	}
}
