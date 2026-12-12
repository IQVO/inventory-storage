---
id: 0056-bin-level-resync
slug: /adr/0056-bin-level-resync
title: "0056. Bin level resync: re-emit current BinStockLevelChanged levels with reason RESYNC"
sidebar_label: "0056. Bin level resync"
sidebar_position: 56
description: "ADR 0056: ResyncBinLevels re-emits the current level of every (bin, sku, owner) that holds stock or has published a level (at 0 when it went empty) as the ordinary BinStockLevelChanged with reason RESYNC, in keyset batches of 500 through BinLevelEmitter and the outbox. Triggered by the resync-bin-levels [--site] subcommand or an opt-in, capped startup run (BIN_LEVEL_RESYNC_ON_START, default false). Supersedes ADR 0040's no-backfill consequence."
---

# 0056. Bin level resync: re-emit current BinStockLevelChanged levels with reason RESYNC

## Status

Accepted (2026-12-12). Supersedes the "No bootstrap/backfill" consequence of
[ADR 0040](./0040-bin-stock-level-changed-cloudevents.md); everything else in ADR 0040 stands.

## Context

`BinStockLevelChanged` (ADR 0040) is raised only when a ledger change moves a (bin, sku, owner)
level. ADR 0040 shipped without a backfill and named "a sweep that re-emits every pair" as the
follow-up a consumer would need. A consumer that keeps a per-bin level read model
(pick-face-replenishment) has that need: a pair that last moved before the consumer started, or
whose last event left the broker's retention, is unknown to it until its next change. A forward
pick slot that is already below its minimum is then never detected.

## Decision

1. **Use case.** `ResyncBinLevels` walks, in ascending keyset order, every (bin, sku, owner)
   pair a consumer may know: the union of the pairs that hold stock and every pair that has
   already published a level (it has a `bin_sku_levels` version row). It does so 500 pairs per
   transaction (`DefaultResyncBatchSize`). Each batch goes through
   `BinLevelEmitter.Atomically` + `TrackFor` with reason `RESYNC`, exactly like a live change:
   the pair's version row is bumped under its row lock (created at 1 for a pair never seen),
   the level is read after the bump and one outbox row is written per pair in the same
   transaction. A pair that published a level and has since gone to zero (picked out, counted
   to 0, removed or held) is re-emitted at `onHand` 0, so a consumer that lost the zero event
   is corrected. A pair that never published and holds nothing emits nothing (no consumer
   knows it). A bin without a site raises nothing, as in ADR 0040.
2. **Same event.** The event is the ordinary
   `com.warehouse.wms.inventory-storage.stock.BinStockLevelChanged` (dataschema
   `urn:warehouse:inventory-storage:events:BinStockLevelChanged:v1`), on the integration topic
   only, keyed `<bin>:<sku>`. `RESYNC` is added to the `reason` enum. Consumers already ignore
   reasons they do not know and keep the highest version, so a RESYNC level is applied like any
   other level.
3. **Triggers.**
   - Operator one-shot: `inventory resync-bin-levels [--site <site>]`. It needs only Postgres
     (`DATABASE_URL`), runs with no cap, enqueues into the outbox and exits; the running
     service's relay publishes the rows.
   - Opt-in startup run: `BIN_LEVEL_RESYNC_ON_START` (default `false`). When true, every start
     runs the resync in the background (never holding readiness), capped at 50000 pairs and
     10 minutes. A failure or a run cut at the cap is logged at ERROR and never fails the boot.
     The run holds a Postgres session advisory lock (`pg_try_advisory_lock`, fixed key
     `0x005600005253594e`, `startupResyncLockKey`) for its whole length, so with several
     replicas only one runs it; a replica that finds the lock held logs at INFO and skips.
     The lock lives on a dedicated connection to `MIGRATIONS_DATABASE_URL`, the direct
     (non-PgBouncer) DSN of ADR 0022/0023, opened for the run and closed after it (unlock,
     then close). It never goes through the runtime pool: `DATABASE_URL` is PgBouncer in
     transaction mode, which returns the server session to its pool after each statement, so
     a session lock there would be shared with other clients and its unlock would land on
     another session. If the pod dies, its TCP connection closes and Postgres frees the lock.
     If that direct connection drops mid-run (Postgres restart, network cut), the lock is
     freed silently while the run goes on, so another replica starting then may run it too;
     the accepted cost is one extra burst of RESYNC version bumps, as for a restart.
     When `MIGRATIONS_DATABASE_URL` is unset the startup run is skipped with an ERROR naming
     it (the boot goes on); run the subcommand instead.
     Every start still tries the lock, so each restart or rollout runs the resync again once
     no other replica holds it (one more burst of version bumps per start).
4. **Concurrency.** A concurrent live change of the same pair either commits first (the resync
   carries its result at a higher version) or waits on the version row and emits after it, so a
   consumer that keeps the highest version is never set back. Batches commit independently; a
   failed run is re-run safely (it only bumps the versions again).

## Consequences

- A consumer can recover its whole level read model without a REST read and without a second
  ledger.
- Each run bumps the version of every listed pair (stocked, or published before) and writes one
  outbox row per pair; the
  outbox and the topic carry that burst. The startup run stays off by default for that reason.
- No REST endpoint, no new event type and no analytics variant is added.
- The chart renders `BIN_LEVEL_RESYNC_ON_START` at the code default `false`
  (`config.binLevelResyncOnStart`).
