package ports

import "context"

// DemandGuard serialises the reservations of one demand (ADR 0059). Lock is
// the first statement of the UnitOfWork scope that runs a reservation
// request: while it is held no other request of the same demandRef can read,
// expire or commit, so the read of the demand's reservations under it is the
// last word on whether this request is a replay.
//
// The lock lasts until the scope ends. The Postgres adapter takes a
// transaction-scoped advisory lock on the scope's transaction (released by
// the commit or rollback, never a session lock: PgBouncer transaction
// pooling, ADR 0022) and returns a no-op release. A guard with no
// transaction to end its lock (the in-memory twin) releases it through the
// returned func, which the caller runs once the scope has ended.
type DemandGuard interface {
	Lock(ctx context.Context, demandRef string) (release func(), err error)
}
