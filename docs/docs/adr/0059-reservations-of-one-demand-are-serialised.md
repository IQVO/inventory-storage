---
id: 0059-reservations-of-one-demand-are-serialised
slug: /adr/0059
title: "0059. Reservations of one demand are serialised by a transaction advisory lock"
sidebar_label: "0059. One demand's reservations are serialised"
sidebar_position: 59
description: "ADR 0059: ReserveStock and ReserveFullCases take a transaction-scoped advisory lock per demandRef (pg_advisory_xact_lock) first in their commit scope and re-read the demand there, so two identical first attempts at the same moment hold the stock once. No migration, no event, no contract change."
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
2. **Lock, then re-read, then write.** `ReserveStock.commit` (also used by
   `ReserveFullCases`) takes the demand lock FIRST in its
   `Levels.Atomically` scope, re-reads `FindByDemandRef` in the same scope
   and, when an ACTIVE reservation that is not past its timeout matches the
   request (`isReplayOf`, or the full-case rule), ends the scope without a
   write and returns that reservation: the answer a later replay gets. A
   reservation is still live at exactly `expiresAt` (the lazy-expiry rule,
   `now.After(expiresAt)`). Otherwise the stock saves, the reservation and
   `StockReserved` commit as before.
3. **The fast path stays.** The pre-transaction `activeReservationFor` (and
   `ReserveFullCases.replay`) still answers ordinary retries without a lock
   and still does lazy expiry. Only the in-scope re-read is the guarantee.
4. **Distinct lines are untouched.** The lock serialises one demand's
   commits; two lines of one order both reserve, one after the other.
5. **Nothing else changes.** No migration (data may already hold duplicates a
   unique index would refuse, and a unique index cannot express the
   line-less replay rule), no new event, no REST/AsyncAPI change.

### Lock order

Every writer of reservations and the locks it takes, in order:

| Writer | Locks, in order |
|---|---|
| `ReserveStock` / `ReserveFullCases` commit | demand lock -> stock unit rows (optimistic version) -> reservation row -> bin level rows (flush) -> outbox |
| lazy expiry (`expireIfDue`), `RevokeReservation`, `ConfirmPick` | stock unit rows -> reservation row -> bin level rows -> outbox (no demand lock) |
| stows that draw the staged ledger (ADR 0058) | staged row -> bin / bin level / stock unit rows (no demand lock) |
| receipt, receiving hold (ADR 0058) | staged row -> outbox (no demand lock) |

The demand lock is taken only by the reservation commit and always before any
row lock of that transaction, and no holder of the demand lock waits for
another demand lock. A transaction waiting for the demand lock therefore holds
no stock or staged row (pinned by
`TestPostgres_DemandGuard_AWaiterHoldsNoStockRowLock`: while demand D is
locked, a reservation of another demand on the same stock row commits).

One case is outside that rule: under an `Idempotency-Key` request
transaction ([ADR 0018](/docs/adr/0018)) the fast path's lazy expiry writes
join the request transaction, so a request can hold a stock row it just
released when it reaches the demand lock. A cycle needs a second request of
the same demand that holds the demand lock, decided on that same row before
the expiry and saves it: Postgres then aborts one with `40P01` (a 500). The
alternative, today, is the optimistic `409` on the same row; both are
retried by the caller.

## Consequences

- Two identical first attempts at the same moment hold the stock once and
  publish one `StockReserved`; both callers get the same reservation.
- A demand with many lines commits its lines one at a time. A commit holds the
  lock for one short transaction (a few row writes), so the queue is bounded
  by the lines of one order; other demands never wait.
- The pre-transaction allocation decision is unchanged: a request that loses
  the lock to an identical one discards its decision; one that loses a stock
  row race still gets the optimistic `409`.

## Verification

- `internal/application/usecases/reserve_stock_race_test.go`: two goroutines,
  same request, memory twin -> one reservation, one decrement, one event;
  two lines of one demand both reserve.
- `internal/application/usecases/reserve_demand_guard_test.go`: the full-case
  path, the `expiresAt` boundary (equal = replay, +1ns = new), a refused lock
  writes nothing, the lock is taken before any stock save.
- `internal/adapters/outbound/postgres/demand_guard_integration_test.go`
  (testcontainers): 8 concurrent identical requests -> one ACTIVE row and one
  `StockReserved` outbox row; distinct lines both reserve; the lock-order
  barrier; no lock outside a transaction.
- `cmd/inventory/demand_guard_wiring_test.go`: the composition root wires the
  Postgres guard into `POST /reservations` and the full-case reservation.
