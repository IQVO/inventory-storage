package usecases

import (
	"context"
	"errors"
	"fmt"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// DefaultResyncBatchSize is how many (bin, sku, owner) pairs one
// ResyncBinLevels transaction re-emits (ADR 0056). It bounds the version row
// locks one batch holds and the outbox rows it writes in one commit.
const DefaultResyncBatchSize = 500

// ResyncBinLevelsCommand scopes one run.
type ResyncBinLevelsCommand struct {
	// Site, when set, re-emits only the bins whose effective site it is (the
	// site_code the event would carry). Empty = every site.
	Site shared.SiteID
	// MaxPairs caps how many events the run emits; 0 = no cap. A run that
	// stops at the cap with pairs left reports Truncated.
	MaxPairs int
}

// ResyncResult reports what one run did.
type ResyncResult struct {
	// Emitted is the number of BinStockLevelChanged (reason RESYNC) enqueued.
	Emitted int
	// Skipped is the number of listed pairs not emitted: a bin of another
	// site than Command.Site, or a bin without a site (not registered, or no
	// site custody and no location-code id), which never raises a level.
	Skipped int
	// Batches is the number of committed transactions.
	Batches int
	// Truncated is true when the run stopped at MaxPairs with pairs left.
	Truncated bool
}

// ResyncBinLevels re-emits the CURRENT level of every (bin, sku, owner) that
// holds stock or has published a level as an ordinary BinStockLevelChanged
// with reason RESYNC (ADR 0056), so
// a consumer that never saw a pair (it started after the pair last moved, or
// the event left the broker's retention) learns it without a REST read.
//
// Pairs are walked in ascending (bin, sku, owner) keyset order, Batch pairs
// per transaction. Each batch goes through BinLevelEmitter.Atomically +
// TrackFor, exactly like a live change: the pair's version row is bumped
// (created at 1 for a pair never seen) under its row lock, the level is read
// after the bump, and one outbox row is written per pair in the same
// transaction. A concurrent pick of the same pair therefore either commits
// first (the resync carries its result at a higher version) or waits and
// emits after it; a consumer that keeps the highest version is never set
// back. A pair that has published a level is re-emitted even when it holds
// nothing now (at on_hand 0), so a consumer that lost the zero event is
// corrected; only a pair that never published and holds no stock emits
// nothing.
//
// Batches commit independently: a failure returns the error with the earlier
// batches already enqueued, which is harmless (re-running only bumps the
// versions again).
type ResyncBinLevels struct {
	Pairs     ports.LevelPairs
	Locations ports.LocationRepo
	// Levels is the same emitter the stock-moving use cases use; required.
	Levels     *BinLevelEmitter
	UnitOfWork ports.UnitOfWork
	// BatchSize is the pairs per transaction; 0 = DefaultResyncBatchSize.
	BatchSize int
}

// errNoLevelEmitter: a resync without an emitter would silently do nothing.
var errNoLevelEmitter = errors.New("resync bin levels: no level emitter wired")

// Execute runs the resync. ctx is checked between batches.
func (uc *ResyncBinLevels) Execute(ctx context.Context, cmd ResyncBinLevelsCommand) (ResyncResult, error) {
	var res ResyncResult
	if uc.Levels == nil {
		return res, errNoLevelEmitter
	}
	batch := uc.BatchSize
	if batch <= 0 {
		batch = DefaultResyncBatchSize
	}
	var cursor shared.BinLevelPair
	for {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		page, stop, err := uc.runBatch(ctx, cmd, cursor, batch, &res)
		if err != nil {
			return res, fmt.Errorf("resync bin levels: %w", err)
		}
		res.Batches++
		if stop || len(page) < batch {
			return res, nil
		}
		cursor = page[len(page)-1]
	}
}

// runBatch lists one page after cursor and tracks its pairs in one
// transaction. stop is true when the cap was reached.
func (uc *ResyncBinLevels) runBatch(ctx context.Context, cmd ResyncBinLevelsCommand, cursor shared.BinLevelPair, batch int, res *ResyncResult) ([]shared.BinLevelPair, bool, error) {
	var page []shared.BinLevelPair
	stop := false
	emitted, skipped := 0, 0
	err := uc.Levels.Atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		page, stop, emitted, skipped = nil, false, 0, 0
		var err error
		if page, err = uc.Pairs.ListLevelPairsAfter(ctx, cursor, batch); err != nil {
			return err
		}
		for _, p := range page {
			ok, err := uc.inScope(ctx, p.Bin, cmd.Site)
			if err != nil {
				return err
			}
			if !ok {
				skipped++
				continue
			}
			if cmd.MaxPairs > 0 && res.Emitted+emitted >= cmd.MaxPairs {
				stop = true
				return nil
			}
			if err := uc.Levels.TrackFor(ctx, shared.BinLevelResync, p.Bin, p.SKU, p.Owner); err != nil {
				return err
			}
			emitted++
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	res.Emitted += emitted
	res.Skipped += skipped
	res.Truncated = stop
	return page, stop, nil
}

// inScope reports whether bin raises a level (it has a site) and, when site
// is set, whether that site is it. It mirrors the emitter's own site
// resolution, so a skipped pair is exactly one the emitter would drop.
func (uc *ResyncBinLevels) inScope(ctx context.Context, id shared.BinId, site shared.SiteID) (bool, error) {
	bin, err := uc.Locations.FindByID(ctx, id)
	if err != nil {
		return false, err
	}
	if bin == nil {
		return false, nil
	}
	effective := bin.EffectiveSite()
	return effective != "" && (site == "" || effective == site), nil
}
