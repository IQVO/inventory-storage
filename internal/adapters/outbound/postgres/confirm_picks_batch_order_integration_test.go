//go:build integration

package postgres_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/relocation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// firstRowPause stops the writer right after its first row save, a bin or
// a stock unit (its row lock held), until resumed.
type firstRowPause struct {
	once          sync.Once
	saved, resume chan struct{}
}

func newFirstRowPause() *firstRowPause {
	return &firstRowPause{saved: make(chan struct{}), resume: make(chan struct{})}
}

func (p *firstRowPause) after() {
	p.once.Do(func() {
		close(p.saved)
		<-p.resume
	})
}

type pausedStock struct {
	ports.StockRepo
	p *firstRowPause
}

func (s pausedStock) Save(ctx context.Context, u *stock.StockUnit) error {
	if err := s.StockRepo.Save(ctx, u); err != nil {
		return err
	}
	s.p.after()
	return nil
}

type pausedBins struct {
	ports.LocationRepo
	p *firstRowPause
}

func (s pausedBins) Save(ctx context.Context, b *location.Bin) error {
	if err := s.LocationRepo.Save(ctx, b); err != nil {
		return err
	}
	s.p.after()
	return nil
}

// A two-bin batch (units a and b in bins A and B) and a relocation from A
// to B run together. The relocation writes bins A, B, then A's unit. The
// batch writes bins before units, each ascending (ADR 0059), so paused after
// its first row it holds bin A and the relocation waits for A holding
// nothing. Writing units first, or bins descending, ends in 40P01.
func TestPostgres_ConfirmPicksForOrderAcrossTwoBinsAndARelocation_DoNotDeadlock(t *testing.T) {
	f := newGuardFixture(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	orderOnTwoUnits(t, f, "cpr", "it-cpr-order", now)
	// A relocation moves within one site.
	for _, q := range []string{`UPDATE bins SET site_id = 'S1' WHERE id LIKE 'cpr-BIN-%'`, `UPDATE stock_units SET site_id = 'S1' WHERE id LIKE 'su-cpr-%'`} {
		if _, err := f.pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	sku, _ := shared.NewSKU(orderSKU)
	locations := postgres.NewLocationRepo(f.pool)

	pause := newFirstRowPause()
	confirmed := make(chan error, 1)
	go func() {
		_, err := f.confirmPicks(pausedStock{f.stock, pause}, pausedBins{locations, pause}, now).Execute(ctx, pickOfLineOne("evt-cpr-1", "it-cpr-order"))
		confirmed <- err
	}()
	<-pause.saved

	relocate := &usecases.RelocateStock{Stock: f.stock, Locations: locations, Relocations: postgres.NewRelocationRepo(f.pool),
		Events: postgres.NewOutboxPublisher(f.pool, stubEncoder{}), Clock: &fixedClock{t: now}, UnitOfWork: postgres.NewUnitOfWork(f.pool)}
	relocated := make(chan error, 1)
	go func() {
		_, err := relocate.Execute(ctx, usecases.RelocateStockCommand{SKU: sku, FromBin: "cpr-BIN-a", ToBin: "cpr-BIN-b", Quantity: mustQty(t, 3), Reason: relocation.ReasonManual, SourceRef: "it-cpr"})
		relocated <- err
	}()
	time.Sleep(500 * time.Millisecond)
	close(pause.resume)
	awaitBoth(t, confirmed, relocated)
}

// A batch with one timed-out reservation (on the higher unit) and one ACTIVE
// reservation (on the lower unit), against a reservation of another demand
// drawing on both units. The batch's lazy expiry writes through the batch's
// ordered buffer (ADR 0059), so its first stock row is the LOWER unit and
// the other request waits for it holding nothing. An expiry written straight
// to the repo would take the higher unit first and end in 40P01.
func TestPostgres_ConfirmPicksForOrderWithALazyExpiry_DoesNotDeadlock(t *testing.T) {
	f := newGuardFixture(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	orderOnTwoUnits(t, f, "cpx", "it-cpx-order", now)
	// res-cpx-1 (on unit b) timed out a minute ago.
	if _, err := f.pool.Exec(ctx, `UPDATE reservations SET expires_at = $2 WHERE id = $1`, "res-cpx-1", now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	sku, _ := shared.NewSKU(orderSKU)

	pause := newFirstRowPause()
	confirmed := make(chan error, 1)
	go func() {
		result, err := f.confirmPicks(pausedStock{f.stock, pause}, postgres.NewLocationRepo(f.pool), now).Execute(ctx, pickOfLineOne("evt-cpx-1", "it-cpx-order"))
		if err == nil && (result.Expired != 1 || result.Confirmed != 1) {
			t.Errorf("batch = %+v, want 1 expired and 1 confirmed", result)
		}
		confirmed <- err
	}()
	<-pause.saved

	reserved := make(chan error, 1)
	go func() {
		_, err := f.reserveAt(f.stock, now).Execute(ctx, sku, mustQty(t, 12), "it-cpx-other")
		reserved <- err
	}()
	time.Sleep(500 * time.Millisecond)
	close(pause.resume)
	awaitBoth(t, confirmed, reserved)
	f.assertStockMatchesActive(t)
}
