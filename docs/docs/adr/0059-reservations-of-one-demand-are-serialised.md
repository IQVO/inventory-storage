---
id: 0059-reservations-of-one-demand-are-serialised
slug: /adr/0059
title: "0059. Reservations of one demand are serialised by a transaction advisory lock"
sidebar_label: "0059. One demand's reservations are serialised"
sidebar_position: 59
description: "ADR 0059: ReserveStock and ReserveFullCases run each request as one transaction scope whose first statement is a transaction-scoped advisory lock per demandRef (pg_advisory_xact_lock); the replay read, the lazy expiry, the allocation and the commit happen under it, and every multi-unit stock write is in ascending unit id, so two identical first attempts at the same moment hold the stock once and no two reservation requests deadlock. No migration, no event, no contract change."
---

# 0059. Reservations of one demand are serialised by a transaction advisory lock

## Status

Accepted (2026-12-13). Hardens the replay guard of [ADR 0003](./0003-revocable-reservations.md)
(revocable reservations) and [ADR 0036](./0036-per-line-confirm-pick.md) (the line-aware
replay rule). Safe behind PgBouncer transaction pooling ([ADR 0022](./0022-horizontal-autoscaling-and-pgxpool-tuning.md)).

## Context

`ReserveStock` answers a retry of an ACTIVE reservation (same demandRef, SKU,
quantity, owner and line) with that reservation instead of reserving again.
The check read the demand's reservations BEFORE the commit transaction, so two
identical first attempts arriving together could both find nothing and both
commit: two ACTIVE reservations, the stock held twice, two `StockReserved`.
Nothing in the schema prevents it (migration 0004's `demand_ref` index is not
a uniqueness constraint). The code comment and `REST_AUDIT.md` called the
guard best effort.

## Decision

1. **A demand lock.** New port `ports.DemandGuard.Lock(ctx, demandRef)`. The
   Postgres adapter runs `SELECT pg_advisory_xact_lock(<ns>, hashtext($1))` on
   the UnitOfWork's transaction (`ns` = `0x49535256`, so no other advisory use
   collides). The lock is released by the transaction's commit or rollback. A
   session lock (`pg_advisory_lock`) is never used: behind PgBouncer
   transaction pooling it would stay on a server connection another client
   gets next. Called with no transaction on ctx it returns
   `ErrDemandGuardNoTransaction` instead of a lock that guards nothing. The
   in-memory twin is a keyed lock released by the func `Lock` returns, which
   the use case runs after the scope ends; a waiter gives up when its ctx
   ends.
2. **One scope, the lock first.** `ReserveStock` (and `ReserveFullCases`,
   which shares it) runs each request as ONE `Levels.Atomically` scope whose
   first statement is the demand lock. Under it, in order: the replay read
   (`FindByDemandRef`), the lazy expiry of the demand's timed-out
   reservations, the replay match (`isReplayOf`, or the full-case rule), the
   stock read, the allocation and the commit (`StockReserved`). A reservation
   is still live at exactly `expiresAt` (the lazy-expiry rule,
   `now.After(expiresAt)`). Under an `Idempotency-Key` request transaction
   ([ADR 0018](./0018-idempotency-key-middleware.md)) the scope joins that transaction and the
   demand lock is still its first lock after the key row. Of two requests of
   one demand the second waits for the lock and then reads what the first
   committed: an identical request gets the first one's reservation, a
   different line reserves on fresh stock rows.
3. **The scope's writes are ordered.** The stock unit and reservation saves of
   the scope (the lazy expiry's releases and the draw's decrements) are held
   back and written after the decision: the stock units in ascending unit id
   (a unit the expiry released and the draw then took is written once, with
   both changes), then the reservations. The reads of the scope see the
   held-back units, so the draw still draws on what the expiry released. The
   bin level rows are advanced afterwards in (bin, sku, owner) order by the
   level emitter, as before.
4. **What the scope writes depends on how the decision ends.** The writes of
   the lazy expiry are copied when the expiry ends, before any draw.
   - Success: every held-back write (expiry, draw, the new reservation).
   - A declared refusal, `ErrInsufficientUsable`, which the check before the
     draw decides: only the copied expiry, so no draw is ever written. On a
     request without an `Idempotency-Key` it commits, as it did when expiry ran
     in a scope of its own. Under an `Idempotency-Key` the scope joins the
     request transaction, and the middleware rolls that whole transaction back
     on a retryable refusal (`insufficient-usable`, ADR 0053), the expiry
     included; the next read of the demand expires the reservation again.
   - Any other error (an expiry that fails midway, a failure after the draw
     such as the id sequence): nothing is written and the error rolls the
     scope back whole.
5. **Distinct lines are untouched.** The lock serialises one demand's
   requests; two lines of one order both reserve, one after the other.
6. **Nothing else changes.** No migration (data may already hold duplicates a
   unique index would refuse, and a unique index cannot express the
   line-less replay rule), no new event, no REST/AsyncAPI change beyond the
   description of `POST /reservations`.

### Lock order

Every transaction of this service writes its rows by class in one order:
bin rows, then stock unit rows, then reservation rows, then container and
tote rows, each class in ascending id (level rows and the outbox last). The
writers of reservations, bins, stock rows, containers, totes or the staged
ledger, and the locks each takes, in order:

| Writer (file:line of the ordered write) | Locks, in order |
|---|---|
| `ReserveStock` / `ReserveFullCases` (`reserve_ordered_writes.go:79`; one scope; under an Idempotency-Key the key row comes first) | demand lock -> stock unit rows of the expiry AND the draw, ascending unit id (optimistic version) -> reservation rows (expired ones and the new one, ascending id) -> bin level rows in (bin, sku, owner) order -> outbox |
| `RevokeReservation`, lazy expiry from `GetReservationsByDemandRef` (`reservation_expiry.go:44`) | stock unit rows of the allocations, ascending unit id -> reservation row -> bin level rows -> outbox (no demand lock) |
| `ConfirmPick` (`confirm_pick.go:70`, written by `confirm_pick_ordered_writes.go:113`) | (its own lazy expiry first, in a scope of its own: stock rows ascending -> reservation row) then one pick scope: bin rows ascending -> stock unit rows ascending -> reservation row -> the emptied container row of a whole-case pick (`container_unit_exit.go:29`, held back) -> bin level rows -> outbox |
| `ConfirmPicksForOrder` (`confirm_picks_for_order.go:187`, flushed at `:191`) | processed-event claim -> order pick counter -> ONE pick scope for the whole batch (every reservation's lazy expiry and pick): bin rows ascending -> stock unit rows ascending (a row two reservations share written once) -> reservation rows ascending -> container rows ascending LPN -> bin level rows -> outbox |
| `GetReservationsByDemandRef` (`get_reservations_by_demand_ref.go:44`, `:57`) | each timed-out reservation expired in a transaction of its own (`expireAllIfDue`), stock rows ascending -> reservation row |
| `ReleaseTransferAllocation` (`release_transfer_allocation.go:230`) | one reservation: stock unit rows ascending -> reservation row -> ledger -> outbox |
| `AllocateTransferStock` (`allocate_transfer_stock.go:196`) | stock unit rows ascending unit id -> reservation row -> transfer ledger -> outbox |
| `RelocateStock` (and the relocation and replenishment task handlers that call it) (`relocate_stock.go:151`) | bins in id order -> stock unit rows ascending unit id -> relocation row -> level rows -> outbox |
| `StowTote` (`stow_tote.go:147`, `:150`, `:82`) | bins in id order -> stock unit rows ascending unit id -> tote row -> level rows -> outbox |
| `FillTote` (`fill_tote.go:98`, `:108`, `:111`) | bin row -> one stock unit row -> tote row -> level rows -> outbox |
| `RunCycleCount` shortfall (`run_cycle_count.go:171`, `:175`) | stock unit rows ascending unit id (the units are chosen in count order, written in id order) -> level rows -> outbox |
| `ReconcileCountOverage` approve (ADR 0057) (`reconcile_count_overage.go:121`, `:124`, `:127`) | bin row -> one new stock unit row -> overage row -> level rows -> outbox |
| `BreakCase` (`break_case.go:223`, `:229`, `:235`) | bins in id order -> the case's unit row, then an INSERT of a new loose unit (a row no other transaction holds) -> container row -> level rows -> outbox |
| `StowContainer` first stow and restow (`stow_container.go:150`-`:156`, `:189`-`:195`) | bin rows (two in id order on a restow) -> one stock unit row -> container row -> level rows -> outbox |
| `StowTransferStock` (`stow_transfer_stock.go:251`, each leg at `:281`, `:284`) | staged row (ADR 0058) -> per leg, in ascending bin id: bin row -> an INSERT of a new stock unit -> level rows -> outbox |
| `StowStock` (`stow_stock.go:107`, `:110`) | (staged row, ADR 0058, when it draws on it) -> bin row -> one stock unit row -> level rows -> outbox |
| receipt, receiving hold, disposition (ADR 0058) | staged row / held unit row -> outbox; no existing stock unit row |
| bin level resync (ADR 0056) | level rows only |

Why no cycle exists among these writers:

- **Through the demand lock.** Only a reservation request takes it, always as
  its first lock (after the key row of its own Idempotency-Key, which no other
  demand's request ever waits for), and no holder waits for a second demand
  lock. A request waiting for a demand lock holds no stock, reservation or
  staged row. Pinned by `TestPostgres_DemandGuard_AWaiterHoldsNoStockRowLock`
  and `TestPostgres_DemandGuard_LazyExpiryUnderARequestTransaction_DoesNotDeadlock`
  (same demand under request transactions; with the lock taken only in a
  commit scope after the expiry it ended in `40P01`).
- **Through stock rows.** Every writer above that writes more than one
  existing stock unit row writes them in ascending unit id, so two
  transactions that share rows both lock the lower one first; one waits for
  the other instead of each holding what the other needs. The second then
  usually finds a row the first changed and gets the optimistic `409`
  (`ErrConcurrentModification`). Pinned by
  `TestPostgres_DemandGuard_CrossDemandLazyExpiry_DoesNotDeadlock` (two
  reservation requests; with the rows written in expiry-then-draw order it
  ended in `40P01`) and
  `TestPostgres_RevokeAndAReservationOfAnotherDemand_DoNotDeadlock` (a revoke
  of a reservation drawn forward face first, i.e. [higher id, lower id]; with
  the revoke walking allocations in that order it ended in `40P01`). The
  Postgres reservation repo loads allocations by stock unit id, but the
  writers sort them themselves and do not rely on that.
- **Reservation rows after stock rows.** Every writer writes its reservation
  rows only after its stock rows.
- **Bin rows before stock rows.** The writers that write bin rows (stows,
  relocation, tote stow and fill, transfer stow, case break, confirm-pick)
  write them before their stock rows, each set in ascending id; a
  reservation request writes no bin row. A transfer stow places its legs in
  ascending bin id after checking that every leg fits, so a refusal writes
  nothing. Pinned by
  `TestPostgres_StowTransferStockAndRelocateStock_DoNotDeadlock` (legs
  [higher bin, lower bin] against a relocation between them; placed in
  request order it ended in `40P01`) and
  `TestPostgres_ConfirmPicksForOrderAcrossTwoBinsAndARelocation_DoNotDeadlock`
  (a two-bin batch; with stock rows before bins, or bins descending, it
  ended in `40P01`).
- **Container and tote rows after stock and reservation rows.** StowContainer,
  BreakCase and confirm-pick write a container row after their bin, stock and
  reservation rows (the pick scope holds back a whole-case pick's emptied
  container until then); StowTote and FillTote write the tote row after the
  bin and stock rows. Pinned by `TestPostgres_FillToteAndStowTote_DoNotDeadlock`
  (with the fill saving the tote before its bin it ended in `40P01`) and
  `TestConfirmingAWholeCasePick_WritesTheContainerAfterTheReservation`.
- **Bin level rows last, in one order.** Every writer advances bin level rows
  at the end of its transaction, sorted by (bin, sku, owner).
- **The staged ledger (ADR 0058).** Its writers lock the staged row first and
  then write at most one existing stock unit row (or insert new ones) and level
  rows; a reservation request never touches a staged row. No cycle through
  the staged row.

**Writers of several reservations in one transaction.** `ConfirmPicksForOrder`
is the only use case that resolves more than one reservation in one
transaction (besides the reservation scope's own lazy expiry). It writes the
whole batch through one ordered buffer, so its stock rows are ascending across
the batch, not per reservation; the batch's lazy expiry of a timed-out
reservation writes through the same buffer
(`TestPostgres_ConfirmPicksForOrderWithALazyExpiry_DoesNotDeadlock`; written
straight to the repo it ended in `40P01`). Pinned by
`TestPostgres_ConfirmPicksForOrderAndAReservationOfAnotherDemand_DoNotDeadlock`
(two reservations of one order line, the first on the higher unit id, against a
reservation of another demand drawing on both units; with the batch written
reservation by reservation it ended in `40P01`) and
`TestPostgres_ConfirmPicksForOrder_AFailureRollsTheWholeBatchBack` (a failure
on the second reservation leaves both ACTIVE, nothing picked, the event
unclaimed). `GetReservationsByDemandRef` expires each reservation in its own
transaction; revoke, confirm-pick and transfer release touch one reservation;
the housekeeping sweeper deletes processed-event and idempotency rows only.

## Consequences

- Two identical first attempts at the same moment hold the stock once and
  publish one `StockReserved`; both callers get the same reservation.
- A replay also takes the lock: a retry waits while a request of the same
  demand is committing. A request holds the lock for one short transaction,
  so the queue is bounded by the lines of one order; other demands never wait
  for the lock.
- A request decides its allocation under the lock, so it never loses a stock
  row race to a request of its own demand. A request of another demand that
  touches the same rows meanwhile makes the later writer fail with the
  optimistic `409` `concurrent-modification`. The loser's lazy expiry rolls
  back with it (it is redone on the next read of the demand), and the caller
  must retry: the `409` is RETRYABLE and an Idempotency-Key is released, not
  stored, on it. Under contention this is more often than on the old path,
  where the lazy expiry committed in a scope of its own. Two reservation
  requests never deadlock.

## Verification

- `internal/application/usecases/reserve_stock_race_test.go`: two goroutines,
  same request, arriving at the lock together, memory twin -> one
  reservation, one decrement, one event; two lines of one demand both
  reserve.
- `internal/application/usecases/reserve_demand_guard_test.go`: the full-case
  path, the `expiresAt` boundary (equal = replay, +1ns = expired and a new
  reservation), a refusal keeps the lazy expiry, a refused lock reads and
  writes nothing, the lock comes before the replay read and every write, the
  scope's stock rows are written in ascending unit id, the lock is released
  after a replay and after a refusal.
- `internal/adapters/outbound/postgres/demand_guard_integration_test.go`,
  `demand_guard_expiry_integration_test.go` and
  `demand_guard_cross_integration_test.go` (testcontainers): 8 concurrent
  identical requests -> one ACTIVE row and one `StockReserved` outbox row;
  distinct lines both reserve; the three lock-order barriers; a refusal
  commits the lazy expiry; no lock outside a transaction.
- `demand_guard_outcome_integration_test.go`: a failure after the draw
  persists nothing (the stock rows reserve exactly what is ACTIVE); two
  timed-out reservations of one demand on one unit are both released.
- `stock_row_order_integration_test.go`: a revoke of a reservation drawn
  forward face first and a reservation of another demand on the same two
  units do not deadlock.
- `internal/application/usecases/reserve_scope_outcome_test.go`: one test per
  outcome (success, declared refusal, error after the draw, an expiry that
  fails midway).
- `internal/adapters/outbound/memory/demand_guard_test.go`: one demand at a
  time, a waiter gives up when its ctx ends and leaves no entry behind.
- `cmd/inventory/demand_guard_wiring_test.go`: the composition root wires the
  Postgres guard into `POST /reservations` and the full-case reservation.
- `features/demand_ref.feature`: "two identical reservation requests at the
  same moment hold the stock once" over the HTTP adapter; the two requests
  are made to meet at the demand read, so without the guard the scenario
  fails.
