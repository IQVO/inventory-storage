package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	kafkaadapter "github.com/claudioed/inventory-storage/internal/adapters/outbound/kafka"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/system"
	"github.com/claudioed/inventory-storage/internal/application/errdesc"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// resyncCommand is the operator subcommand: `inventory resync-bin-levels
// [--site <site>]` (ADR 0056).
const resyncCommand = "resync-bin-levels"

// startupResyncMaxPairs bounds the opt-in startup resync: a site larger than
// this is resynced with the operator subcommand, and the startup run says so
// at ERROR. startupResyncTimeout stops a slow database from keeping the run
// alive for the whole life of the pod.
const (
	startupResyncMaxPairs = 50000
	startupResyncTimeout  = 10 * time.Minute
)

// binLevelResyncer is what both triggers run: usecases.ResyncBinLevels in
// production, a stub in the wiring tests.
type binLevelResyncer interface {
	Execute(ctx context.Context, cmd usecases.ResyncBinLevelsCommand) (usecases.ResyncResult, error)
}

// newResyncBinLevels wires ResyncBinLevels over pool. It enqueues through the
// same transactional outbox as every use case, with the INTEGRATION encoder
// only: BinStockLevelChanged has no analytics variant, and the relay of the
// running service drains the rows (ADR 0056).
func newResyncBinLevels(pool *pgxpool.Pool, clock ports.Clock) *usecases.ResyncBinLevels {
	ledger := postgres.NewBinLevelLedger(pool)
	locations := postgres.NewLocationRepo(pool)
	publisher := postgres.NewOutboxPublisher(pool, kafkaadapter.NewPublisher(nil, postgres.NewReservationRepo(pool)))
	return &usecases.ResyncBinLevels{
		Pairs:      ledger,
		Locations:  locations,
		Levels:     &usecases.BinLevelEmitter{Ledger: ledger, Locations: locations, Events: publisher, Clock: clock},
		UnitOfWork: postgres.NewUnitOfWork(pool),
	}
}

// binLevelResyncOnStart reads BIN_LEVEL_RESYNC_ON_START (default false). An
// unparsable value logs a warning and keeps the default.
func binLevelResyncOnStart(logger *slog.Logger) bool {
	raw := strings.TrimSpace(os.Getenv("BIN_LEVEL_RESYNC_ON_START"))
	if raw == "" {
		return false
	}
	on, err := strconv.ParseBool(raw)
	if err != nil {
		logger.Warn("invalid boolean env var, using default", "key", "BIN_LEVEL_RESYNC_ON_START", "value", raw, "default", false)
		return false
	}
	return on
}

// startupResyncLockKey is the Postgres advisory lock key the startup run
// holds (pg_try_advisory_lock), so only one replica runs it at a time. It is
// fixed and must never be reused for another lock: 0x0056 (ADR 0056) in the
// high bits, "RSYN" in the low ones.
const startupResyncLockKey int64 = 0x0056_0000_5253_594e

// startupLocker takes the startup run's cluster-wide lock without waiting:
// ok is false when another replica holds it. release frees it.
type startupLocker interface {
	TryLock(ctx context.Context) (release func(), ok bool, err error)
}

// errNoDirectDSN skips the startup run: without a direct connection there is
// nothing the session lock can live on.
var errNoDirectDSN = errors.New("MIGRATIONS_DATABASE_URL is not set: the startup resync lock needs a direct (non-PgBouncer) Postgres connection")

// lockConnCloseTimeout bounds the unlock + close of the lock connection.
const lockConnCloseTimeout = 5 * time.Second

// advisoryLocker is the Postgres startupLocker: a session-level
// pg_try_advisory_lock on its OWN direct connection to dsn
// (MIGRATIONS_DATABASE_URL), opened for the lock and held for the whole run.
// Never the runtime pool: DATABASE_URL goes through PgBouncer in transaction
// mode (ADR 0022), which hands the server session back after each statement,
// so a session lock taken there is shared with other clients and its unlock
// lands elsewhere. release unlocks and closes the connection; if the pod dies
// the TCP connection closes and Postgres frees the lock.
type advisoryLocker struct {
	dsn string
	key int64
}

// startupResyncLocker is the lock the startup run takes: on the direct
// MIGRATIONS_DATABASE_URL only, never the DATABASE_URL fallback the migrator
// uses, so with it unset TryLock returns errNoDirectDSN and the run is skipped.
func startupResyncLocker(cfg config) advisoryLocker {
	return advisoryLocker{dsn: cfg.directDatabaseURL, key: startupResyncLockKey}
}

func (l advisoryLocker) TryLock(ctx context.Context) (func(), bool, error) {
	if strings.TrimSpace(l.dsn) == "" {
		return nil, false, errNoDirectDSN
	}
	cfg, err := pgx.ParseConfig(l.dsn)
	if err != nil {
		return nil, false, fmt.Errorf("parse MIGRATIONS_DATABASE_URL for the startup resync lock: %w", err)
	}
	cfg.RuntimeParams["application_name"] = "inventory-storage-startup-resync-lock"
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, false, fmt.Errorf("open the direct connection for the startup resync lock: %w", err)
	}
	closeConn := func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lockConnCloseTimeout)
		defer cancel()
		_ = conn.Close(closeCtx) // a closed session drops its advisory locks
	}
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, l.key).Scan(&ok); err != nil {
		closeConn()
		return nil, false, fmt.Errorf("pg_try_advisory_lock: %w", err)
	}
	if !ok {
		closeConn()
		return nil, false, nil
	}
	return func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lockConnCloseTimeout)
		defer cancel()
		_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, l.key) // the close below frees it anyway
		closeConn()
	}, true, nil
}

// startBinLevelResync runs the opt-in startup resync in the background, so a
// large site never holds readiness, and returns the stop func shutdown calls
// before the pool closes: it cancels the run (it stops between batches; the
// open batch rolls back) and waits for it, bounded by shutdownDrainTimeout.
// It NEVER fails the boot: a failure or a run cut at the cap is logged at
// ERROR, since consumers then still miss levels.
//
// The run holds lock (an advisory lock in production) for its whole length,
// so with several replicas only one runs it; the others log at INFO and skip.
// Every start still tries: a restart, or a later rollout, runs it again once
// the lock is free.
func startBinLevelResync(ctx context.Context, logger *slog.Logger, enabled bool, uc binLevelResyncer, lock startupLocker) func() {
	if !enabled {
		logger.Info("startup bin level resync disabled (BIN_LEVEL_RESYNC_ON_START=false)")
		return func() {}
	}
	runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), startupResyncTimeout)
	done := make(chan struct{})
	go func() {
		defer close(done)
		release, ok, err := lock.TryLock(runCtx)
		switch {
		case err != nil:
			logger.Error("startup bin level resync skipped: could not take its lock; run "+resyncCommand+" if consumers miss levels", "error", errdesc.Safe(err))
			return
		case !ok:
			logger.Info("startup bin level resync skipped: another replica holds its lock", "lock_key", startupResyncLockKey)
			return
		}
		defer release()
		res, err := uc.Execute(runCtx, usecases.ResyncBinLevelsCommand{MaxPairs: startupResyncMaxPairs})
		logResync(logger, "startup bin level resync", res, err)
	}()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(shutdownDrainTimeout):
			logger.Warn("startup bin level resync did not stop before the shutdown drain deadline")
		}
	}
}

// logResync reports one run: INFO when complete, ERROR when it failed or was
// cut at its cap.
func logResync(logger *slog.Logger, what string, res usecases.ResyncResult, err error) {
	attrs := []any{"emitted", res.Emitted, "skipped", res.Skipped, "batches", res.Batches}
	switch {
	case err != nil:
		logger.Error(what+" failed: consumers may still miss bin levels; re-run "+resyncCommand, append(attrs, "error", errdesc.Safe(err))...)
	case res.Truncated:
		logger.Error(what+" stopped at its cap with pairs left: run "+resyncCommand+" to finish", append(attrs, "max_pairs", startupResyncMaxPairs)...)
	default:
		logger.Info(what+" enqueued", attrs...)
	}
}

// parseResyncArgs parses the subcommand's flags.
func parseResyncArgs(args []string) (usecases.ResyncBinLevelsCommand, error) {
	fs := flag.NewFlagSet(resyncCommand, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	site := fs.String("site", "", "re-emit only the bins of this site (default: every site)")
	if err := fs.Parse(args); err != nil {
		return usecases.ResyncBinLevelsCommand{}, fmt.Errorf("%s: %w (usage: %s [--site <site>])", resyncCommand, err, resyncCommand)
	}
	if fs.NArg() != 0 {
		return usecases.ResyncBinLevelsCommand{}, fmt.Errorf("%s: unexpected argument %q (usage: %s [--site <site>])", resyncCommand, fs.Arg(0), resyncCommand)
	}
	return usecases.ResyncBinLevelsCommand{Site: shared.SiteID(strings.TrimSpace(*site))}, nil
}

// runResyncCommand is the one-shot operator run: it needs only Postgres
// (DATABASE_URL, optionally MIGRATIONS_DATABASE_URL / MIGRATIONS_PATH),
// enqueues the levels into the outbox with no cap and exits; the running
// service's relay publishes them.
func runResyncCommand(ctx context.Context, args []string, get func(string) string, logger *slog.Logger) error {
	cmd, err := parseResyncArgs(args)
	if err != nil {
		return err
	}
	databaseURL := strings.TrimSpace(get("DATABASE_URL"))
	if databaseURL == "" {
		return errors.New(resyncCommand + ": DATABASE_URL is required")
	}
	migrationsURL := databaseURL
	if v := strings.TrimSpace(get("MIGRATIONS_DATABASE_URL")); v != "" {
		migrationsURL = v
	}
	migrationsPath := "migrations"
	if v := strings.TrimSpace(get("MIGRATIONS_PATH")); v != "" {
		migrationsPath = v
	}
	pool, err := openPostgresPool(ctx, databaseURL, migrationsURL, migrationsPath, logger)
	if err != nil {
		return err
	}
	defer pool.Close()
	res, err := newResyncBinLevels(pool, system.Clock{}).Execute(ctx, cmd)
	logResync(logger, resyncCommand, res, err)
	return err
}
