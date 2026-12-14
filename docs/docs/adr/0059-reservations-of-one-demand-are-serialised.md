---
id: 0059-reservations-of-one-demand-are-serialised
slug: /adr/0059
title: "0059. Reservations of one demand are serialised by a transaction advisory lock"
sidebar_label: "0059. One demand's reservations are serialised"
sidebar_position: 59
description: "ADR 0059: ReserveStock and ReserveFullCases run each request as one transaction scope whose first statement is a transaction-scoped advisory lock per demandRef (pg_advisory_xact_lock); the replay read, the lazy expiry, the allocation and the commit happen under it, and the scope writes its stock rows in ascending unit id, so two identical first attempts at the same moment hold the stock once and no two reservation requests deadlock. No migration, no event, no contract change."
---

# 0059. Reservations of one demand are serialised by a transaction advisory lock

## Status

Accepted (2026-12-13). Hardens the replay guard of [ADR 0003](/docs/adr/0003)
(revocable reservations) and [ADR 0036](/docs/adr/0036) (the line-aware
replay rule). Safe behind PgBouncer transaction pooling ([ADR 0022](/docs/adr/0022)).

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
   ([ADR 0018](/docs/adr/0018)) the scope joins that transaction and the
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
4. **A refusal keeps the expiry, without an Idempotency-Key.** A refusal
   decided before any reservation write (e.g. insufficient usable stock) ends
   the scope without a reservation, but its lazy expiry is written and, on a
   request without an `Idempotency-Key`, commits, as it did when expiry ran in
   a scope of its own. Under an `Idempotency-Key` the scope joins the request
   transaction, and the middleware rolls that whole transaction back on a
   retryable refusal (`insufficient-usable`, ADR 0053), the expiry included;
   the next read of the demand expires the reservation again.
5. **Distinct lines are untouched.** The lock serialises one demand's
   requests; two lines of one order both reserve, one after the other.
6. **Nothing else changes.** No migration (data may already hold duplicates a
   unique index would refuse, and a unique index cannot express the
   line-less replay rule), no new event, no REST/AsyncAPI change beyond the
   description of `POST /reservations`.

### Lock order

Every writer of reservations, stock rows or the staged ledger, and the locks
it takes, in order:

| Writer | Locks, in order |
|---|---|
| `ReserveStock` / `ReserveFullCases` (one scope; under an Idempotency-Key the key row comes first) | demand lock -> stock unit rows of the expiry AND the draw, in ascending unit id (optimistic version) -> reservation rows (expired ones and the new one, ascending id) -> bin level rows in (bin, sku, owner) order -> outbox |
| `RevokeReservation`, `ConfirmPick`, lazy expiry from `GetReservationsByDemandRef` | stock unit rows of the reservation's allocations -> reservation row -> bin level rows in (bin, sku, owner) order -> outbox (no demand lock) |
| stows that draw the staged ledger (ADR 0058) | staged row -> bin / new stock unit row -> bin level rows in (bin, sku, owner) order -> outbox (no demand lock) |
| receipt, receiving hold (ADR 0058) | staged row -> outbox (no demand lock) |

Why no cycle exists among these writers:

- **Through the demand lock.** Only a reservation request takes it, always as
  its first lock (after the key row of its own Idempotency-Key, which no other
  demand's request ever waits for), and no holder waits for a second demand
  lock. A request waiting for a demand lock holds no stock, reservation or
  staged row. Pinned by `TestPostgres_DemandGuard_AWaiterHoldsNoStockRowLock`
  and `TestPostgres_DemandGuard_LazyExpiryUnderARequestTransaction_DoesNotDeadlock`
  (same demand under request transactions; with the lock taken only in a
  commit scope after the expiry it ended in `40P01`).
- **Across demands, through stock rows.** Two reservation requests of
  different demands can need the same stock rows: one lazy-expires its
  reservation on unit A and draws on unit B while the other expires on B and
  draws on A. Each writes its rows in ascending unit id, so both lock A before
  B and one waits for the other instead of each holding what the other needs.
  The second then finds a row the first changed and gets the optimistic `409`
  (`ErrConcurrentModification`). Pinned by
  `TestPostgres_DemandGuard_CrossDemandLazyExpiry_DoesNotDeadlock` (with the
  rows written in expiry-then-draw order it ended in `40P01`).
- **Reservation rows after stock rows.** The reservation scope writes its
  reservation rows only after its stock rows, the same order as revoke,
  confirm-pick and the read-side lazy expiry, so a revoke of an expired
  reservation and a reservation request expiring it meet on the stock row
  first.
- **Bin level rows last, in one order.** Every writer advances bin level rows
  at the end of its transaction, sorted by (bin, sku, owner), so two writers
  that share level rows take them in the same order.
- **The staged ledger (ADR 0058).** Its writers lock the staged row first and
  then only insert stock unit rows and advance level rows; a reservation
  request never touches a staged row, and a new stock unit row is not one a
  reservation request already holds. No cycle through the staged row.

The order of the stock rows a revoke or a confirm-pick takes among the
allocations of one reservation is unchanged by this record.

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
  optimistic `409` (its lazy expiry rolls back with it and is redone on the
  next read); two reservation requests never deadlock.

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
- `internal/adapters/outbound/memory/demand_guard_test.go`: one demand at a
  time, a waiter gives up when its ctx ends.
- `cmd/inventory/demand_guard_wiring_test.go`: the composition root wires the
  Postgres guard into `POST /reservations` and the full-case reservation.
- `features/demand_ref.feature`: "two identical reservation requests at the
  same moment hold the stock once" over the HTTP adapter; the two requests
  are made to meet at the demand read, so without the guard the scenario
  fails.
