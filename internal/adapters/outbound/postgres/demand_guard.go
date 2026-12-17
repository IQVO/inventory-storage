package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/claudioed/inventory-storage/internal/application/ports"
)

// demandLockNamespace is the first key of every demand lock, so a demand
// lock never collides with an advisory lock taken for another purpose (the
// second key is hashtext(demandRef)). The value is "ISRV" in ASCII.
const demandLockNamespace int32 = 0x49535256

// ErrDemandGuardNoTransaction reports a Lock outside a UnitOfWork: a
// transaction lock taken in autocommit would be released at once and guard
// nothing, so it is refused instead.
var ErrDemandGuardNoTransaction = errors.New("postgres: demand lock needs a unit of work transaction")

// DemandGuard is the Postgres ports.DemandGuard (ADR 0059). Lock runs
// pg_advisory_xact_lock on the transaction bound to ctx: it waits while
// another transaction holds the same demand and is released by that
// transaction's commit or rollback. A session lock (pg_advisory_lock) would
// outlive the transaction on a pooled server connection behind PgBouncer
// transaction pooling (ADR 0022) and is never used.
type DemandGuard struct{}

var _ ports.DemandGuard = DemandGuard{}

func NewDemandGuard() DemandGuard { return DemandGuard{} }

// Lock takes the demand's transaction lock; the returned release is a no-op
// because the transaction's end releases the lock.
func (DemandGuard) Lock(ctx context.Context, demandRef string) (func(), error) {
	tx, ok := txFrom(ctx)
	if !ok {
		return nil, ErrDemandGuardNoTransaction
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`, demandLockNamespace, demandRef); err != nil {
		return nil, fmt.Errorf("postgres: lock demand: %w", err)
	}
	return func() {}, nil
}
