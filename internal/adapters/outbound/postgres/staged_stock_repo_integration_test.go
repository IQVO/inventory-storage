//go:build integration

package postgres_test

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
	"github.com/claudioed/inventory-storage/internal/testsupport/repocontract"
)

func TestStagedStockRepo_Contract(t *testing.T) {
	repocontract.StagedStockRepoContract(t, postgres.NewStagedStockRepo(outboxDB(t)))
}

// A hold and a stow of the same key serialise on the row lock: the second
// transaction reads what the first committed, so the staged quantity never
// goes negative and nothing is moved twice.
func TestStagedStockRepo_LockSerialisesConcurrentDraws(t *testing.T) {
	pool := outboxDB(t)
	repo := postgres.NewStagedStockRepo(pool)
	uow := postgres.NewUnitOfWork(pool)
	ctx := context.Background()
	seed := func(ctx context.Context) error {
		s, err := repo.Lock(ctx, "SKU-STG-C", "")
		if err != nil {
			return err
		}
		if err := s.Receive(4); err != nil {
			return err
		}
		return repo.Save(ctx, s)
	}
	if err := uow.Execute(ctx, seed); err != nil {
		t.Fatal(err)
	}

	locked := make(chan struct{})
	release := make(chan struct{})
	first := make(chan error, 1)
	go func() { first <- uow.Execute(ctx, stowWhileLocked(repo, locked, release)) }()
	<-locked
	second := make(chan [2]int, 1)
	secondErr := make(chan error, 1)
	go func() {
		secondErr <- uow.Execute(ctx, func(ctx context.Context) error {
			s, err := repo.Lock(ctx, "SKU-STG-C", "")
			if err != nil {
				return err
			}
			moved, short, err := s.Hold(3)
			if err != nil {
				return err
			}
			second <- [2]int{moved, short}
			return repo.Save(ctx, s)
		})
	}()
	select {
	case <-second:
		t.Fatal("the hold read the row while the stow held its lock")
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-secondErr; err != nil {
		t.Fatal(err)
	}
	if got := <-second; got != [2]int{1, 2} {
		t.Fatalf("hold after the stow moved %d short %d, want 1 and 2", got[0], got[1])
	}
	var left *stock.StagedStock
	if err := uow.Execute(ctx, func(ctx context.Context) error {
		var err error
		left, err = repo.Lock(ctx, "SKU-STG-C", "")
		return err
	}); err != nil || left.Quantity() != 0 {
		t.Fatalf("left %v, %v", left, err)
	}
}

// A staged total past the int32 range round-trips (reviewer probe L2): the
// column is BIGINT, so a Save never fails to encode a valid total.
func TestStagedStockRepo_ATotalAboveInt32RoundTrips(t *testing.T) {
	pool := outboxDB(t)
	repo := postgres.NewStagedStockRepo(pool)
	ctx := context.Background()
	row, err := repo.Lock(ctx, "SKU-STG-BIG", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{math.MaxInt32, 1} {
		if err := row.Receive(n); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.Save(ctx, row); err != nil {
		t.Fatalf("save %d: %v", row.Quantity(), err)
	}
	got, err := repo.Lock(ctx, "SKU-STG-BIG", "")
	if err != nil || got.Quantity() != math.MaxInt32+1 {
		t.Fatalf("read back %v, %v; want %d", got, err, math.MaxInt32+1)
	}
}

// stowWhileLocked locks the row, signals locked, waits for release, then
// stows 3.
func stowWhileLocked(repo *postgres.StagedStockRepo, locked, release chan struct{}) func(context.Context) error {
	return func(ctx context.Context) error {
		s, err := repo.Lock(ctx, "SKU-STG-C", "")
		if err != nil {
			return err
		}
		close(locked)
		<-release
		if _, _, err := s.Stow(3); err != nil {
			return err
		}
		return repo.Save(ctx, s)
	}
}
