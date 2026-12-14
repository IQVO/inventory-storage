---
id: 0059-reservations-of-one-demand-are-serialised
slug: /adr/0059
title: "0059. Reservations of one demand are serialised by a transaction advisory lock"
sidebar_label: "0059. One demand's reservations are serialised"
sidebar_position: 59
description: "ADR 0059: ReserveStock and ReserveFullCases run each request as one transaction scope whose first statement is a transaction-scoped advisory lock per demandRef (pg_advisory_xact_lock); the replay read, the lazy expiry, the allocation and the commit happen under it, so two identical first attempts at the same moment hold the stock once and no request deadlocks. No migration, no event, no contract change."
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
   in-memory twin is a keyed mutex released by the func `Lock` returns, which
   the use case runs after the scope ends.
2. **One scope, the lock first.** `ReserveStock` (and `ReserveFullCases`,
   which shares it) runs each request as ONE `Levels.Atomically` scope whose
   first statement is the demand lock. Under it, in order: the replay read
   (`FindByDemandRef`), the lazy expiry of the demand's timed-out
   reservations, the replay match (`isReplayOf`, or the full-case rule), the
   stock read, the allocation and the commit (stock saves, reservation,
   `StockReserved`). A reservation is still live at exactly `expiresAt` (the
   lazy-expiry rule, `now.After(expiresAt)`). Under an `Idempotency-Key`
   request transaction ([ADR 0018](/docs/adr/0018)) the scope joins that
   transaction and the demand lock is still its first lock after the key row.
   Of two requests of one demand the second waits for the lock and then reads
   what the first committed: an identical request gets the first one's
   reservation, a different line reserves on fresh stock rows.
3. **A refusal keeps the expiry.** A refusal decided before any reservation
   write (e.g. insufficient usable stock) ends the scope without a
   reservation, but the lazy expiry it made commits, as it did when expiry ran
   in a scope of its own.
4. **Distinct lines are untouched.** The lock serialises one demand's
   requests; two lines of one order both reserve, one after the other.
5. **Nothing else changes.** No migration (data may already hold duplicates a
   unique index would refuse, and a unique index cannot express the
   line-less replay rule), no new event, no REST/AsyncAPI change beyond the
   description of `POST /reservations`.

### Lock order

Every writer of reservations and the locks it takes, in order:

| Writer | Locks, in order |
|---|---|
| `ReserveStock` / `ReserveFullCases` (one scope; under an Idempotency-Key the key row comes first) | demand lock -> stock unit rows of the lazy expiry -> reservation rows -> stock unit rows of the draw (optimistic version) -> new reservation row -> bin level rows (flush) -> outbox |
| lazy expiry from `GetReservationsByDemandRef`, `RevokeReservation`, `ConfirmPick` | stock unit rows -> reservation row -> bin level rows -> outbox (no demand lock) |
| stows that draw the staged ledger (ADR 0058) | staged row -> bin / bin level / stock unit rows (no demand lock) |
| receipt, receiving hold (ADR 0058) | staged row -> outbox (no demand lock) |

The demand lock is taken only by a reservation request and always before any
row lock of the demand's rows in that transaction; no holder of a demand lock
waits for another demand lock, and the writers that take no demand lock never
wait for one. A transaction waiting for the demand lock therefore holds no
stock, reservation or staged row, and no cycle through the demand lock exists.
Pinned by two Postgres barrier tests:
`TestPostgres_DemandGuard_AWaiterHoldsNoStockRowLock` (while demand D is
locked, a reservation of another demand on the same stock row commits) and
`TestPostgres_DemandGuard_LazyExpiryUnderARequestTransaction_DoesNotDeadlock`
(two requests of one demand inside request transactions, one lazy-expiring the
demand's reservation on the shared stock row: both reserve; with the lock taken
only in the commit scope the same test ended in `40P01`).

## Consequences

- Two identical first attempts at the same moment hold the stock once and
  publish one `StockReserved`; both callers get the same reservation.
- A replay also takes the lock: a retry waits while a request of the same
  demand is committing. A request holds the lock for one short transaction,
  so the queue is bounded by the lines of one order; other demands never wait.
- A request decides its allocation under the lock, so it never loses a stock
  row race to a request of its own demand; a race with another demand on the
  same row still gets the optimistic `409`.

## Verification

- `internal/application/usecases/reserve_stock_race_test.go`: two goroutines,
  same request, arriving at the lock together, memory twin -> one
  reservation, one decrement, one event; two lines of one demand both
  reserve.
- `internal/application/usecases/reserve_demand_guard_test.go`: the full-case
  path, the `expiresAt` boundary (equal = replay, +1ns = expired and a new
  reservation), a refusal keeps the lazy expiry, a refused lock reads and
  writes nothing, the lock comes before the replay read and the lazy expiry.
- `internal/adapters/outbound/postgres/demand_guard_integration_test.go` and
  `demand_guard_expiry_integration_test.go` (testcontainers): 8 concurrent
  identical requests -> one ACTIVE row and one `StockReserved` outbox row;
  distinct lines both reserve; the two lock-order barriers; no lock outside a
  transaction.
- `cmd/inventory/demand_guard_wiring_test.go`: the composition root wires the
  Postgres guard into `POST /reservations` and the full-case reservation.
- `features/demand_ref.feature`: "two identical reservation requests at the
  same moment hold the stock once" over the HTTP adapter.
