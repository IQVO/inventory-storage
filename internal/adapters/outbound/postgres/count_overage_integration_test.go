//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	outboundkafka "github.com/claudioed/inventory-storage/internal/adapters/outbound/kafka"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// Count overages (ADR 0057) against a REAL Postgres: the repository, and the
// whole count -> approve path through the transactional outbox with the real
// CloudEvents encoder.

var overageBase = time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)

const pgOverageBin = shared.BinId("WH1-STOR-AMB-A01-01-01-A")

func newPGOverage(t *testing.T, repo *postgres.CountOverageRepo, bin shared.BinId, sku shared.SKU, qty int, at time.Time) *stock.CountOverage {
	t.Helper()
	ctx := context.Background()
	id, err := repo.NextID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	countID, _ := repo.NextCountID(ctx)
	o, err := stock.NewCountOverage(id, stock.OverageSource{CountID: countID, BinID: bin, SKU: sku, OwnerRef: "seller-a", Quantity: shared.Quantity(qty)}, at)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, o); err != nil {
		t.Fatalf("save: %v", err)
	}
	return o
}

func TestCountOverage_RoundTripKeepsWhatTheCountFound(t *testing.T) {
	pool := outboxDB(t)
	repo := postgres.NewCountOverageRepo(pool)
	ctx := context.Background()
	o := newPGOverage(t, repo, pgOverageBin, "SKU-O1", 5, overageBase)

	got, err := repo.FindByID(ctx, o.ID())
	if err != nil || got == nil {
		t.Fatalf("find: %v %v", got, err)
	}
	if got.State() != stock.OverageOpen || got.SKU() != "SKU-O1" || got.OwnerRef() != "seller-a" || got.Quantity().Int() != 5 ||
		got.BinID() != pgOverageBin || got.CountID() != o.CountID() || !got.DetectedAt().Equal(overageBase) || got.Version() != 1 ||
		!got.DecidedAt().IsZero() || got.Note() != "" || got.StockUnitID() != "" {
		t.Fatalf("round trip = %+v", got)
	}
	if missing, err := repo.FindByID(ctx, "co-nope"); err != nil || missing != nil {
		t.Fatalf("unknown id = %v %v, want nil nil", missing, err)
	}
	// A count without a breakdown names no SKU and no owner.
	bare, _ := stock.NewCountOverage("co-bare", stock.OverageSource{CountID: "cc-bare", BinID: pgOverageBin, Quantity: 2}, overageBase)
	if err := repo.Save(ctx, bare); err != nil {
		t.Fatalf("save bare: %v", err)
	}
	if got, _ := repo.FindByID(ctx, "co-bare"); got == nil || got.SKU() != "" || got.OwnerRef() != "" {
		t.Fatalf("bare overage = %+v", got)
	}
}

func TestCountOverage_DecisionIsPersistedAndVersionGuarded(t *testing.T) {
	pool := outboxDB(t)
	repo := postgres.NewCountOverageRepo(pool)
	ctx := context.Background()
	o := newPGOverage(t, repo, pgOverageBin, "", 5, overageBase)

	// Two writers load the same OPEN overage; the first decides it.
	first, _ := repo.FindByID(ctx, o.ID())
	second, _ := repo.FindByID(ctx, o.ID())
	if err := first.Approve("SKU-NEW", "su-1", "found", overageBase.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, first); err != nil {
		t.Fatalf("first decision: %v", err)
	}
	if err := second.Reject("late", overageBase.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, second); !errors.Is(err, usecases.ErrConcurrentModification) {
		t.Fatalf("stale decision = %v, want ErrConcurrentModification", err)
	}

	got, _ := repo.FindByID(ctx, o.ID())
	if got.State() != stock.OverageApproved || got.SKU() != "SKU-NEW" || got.StockUnitID() != "su-1" || got.Note() != "found" ||
		!got.DecidedAt().Equal(overageBase.Add(time.Hour)) || got.Version() != 2 {
		t.Fatalf("decided overage = %+v", got)
	}
}

func TestCountOverage_ListFiltersAndKeyset(t *testing.T) {
	pool := outboxDB(t)
	repo := postgres.NewCountOverageRepo(pool)
	ctx := context.Background()
	a := newPGOverage(t, repo, "WH1-STOR-AMB-A01-01-01-A", "SKU-1", 1, overageBase)
	b := newPGOverage(t, repo, "WH1-STOR-AMB-A02-01-01-A", "SKU-2", 2, overageBase.Add(time.Minute))
	c := newPGOverage(t, repo, "WH1-STOR-AMB-A01-01-01-A", "SKU-3", 3, overageBase.Add(2*time.Minute))
	rejected, _ := repo.FindByID(ctx, b.ID())
	_ = rejected.Reject("no", overageBase.Add(time.Hour))
	if err := repo.Save(ctx, rejected); err != nil {
		t.Fatal(err)
	}

	ids := func(q stock.OverageQuery) []string {
		t.Helper()
		got, err := repo.List(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		out := make([]string, 0, len(got))
		for _, o := range got {
			out = append(out, o.ID())
		}
		return out
	}
	same := func(name string, got []string, want ...string) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s = %v, want %v", name, got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s = %v, want %v", name, got, want)
			}
		}
	}
	same("all, oldest first", ids(stock.OverageQuery{}), a.ID(), b.ID(), c.ID())
	same("open", ids(stock.OverageQuery{State: stock.OverageOpen}), a.ID(), c.ID())
	same("rejected", ids(stock.OverageQuery{State: stock.OverageRejected}), b.ID())
	same("by bin", ids(stock.OverageQuery{BinID: "WH1-STOR-AMB-A01-01-01-A"}), a.ID(), c.ID())
	same("bin and state", ids(stock.OverageQuery{BinID: "WH1-STOR-AMB-A02-01-01-A", State: stock.OverageOpen}))
	same("limit", ids(stock.OverageQuery{Limit: 2}), a.ID(), b.ID())
	same("after the first", ids(stock.OverageQuery{After: &stock.OveragePageAfter{DetectedAt: a.DetectedAt(), ID: a.ID()}}), b.ID(), c.ID())
}

// The schema refuses a row that breaks the lifecycle, whatever the code does.
func TestCountOverage_SchemaRefusesInconsistentRows(t *testing.T) {
	pool := outboxDB(t)
	ctx := context.Background()
	for name, sql := range map[string]string{
		"approved without a unit":    `INSERT INTO count_overages (id, count_id, bin_id, sku, quantity, state, detected_at, decided_at) VALUES ('x1','c','b','S',1,'APPROVED',now(),now())`,
		"approved without a sku":     `INSERT INTO count_overages (id, count_id, bin_id, quantity, state, stock_unit_id, detected_at, decided_at) VALUES ('x2','c','b',1,'APPROVED','su-1',now(),now())`,
		"rejected with a unit":       `INSERT INTO count_overages (id, count_id, bin_id, quantity, state, stock_unit_id, detected_at, decided_at) VALUES ('x3','c','b',1,'REJECTED','su-1',now(),now())`,
		"decided without an instant": `INSERT INTO count_overages (id, count_id, bin_id, quantity, state, detected_at) VALUES ('x4','c','b',1,'REJECTED',now())`,
		"zero quantity":              `INSERT INTO count_overages (id, count_id, bin_id, quantity, state, detected_at) VALUES ('x5','c','b',0,'OPEN',now())`,
		"unknown state":              `INSERT INTO count_overages (id, count_id, bin_id, quantity, state, detected_at) VALUES ('x6','c','b',1,'CLOSED',now())`,
	} {
		if _, err := pool.Exec(ctx, sql); err == nil {
			t.Errorf("%s: the schema accepted it", name)
		}
	}
}

// countWorld wires the count and the decision over real repositories, the
// real unit of work, the real level ledger and the outbox with the real
// CloudEvents encoder, like cmd/inventory does.
type countWorld struct {
	pool      *pgxpool.Pool
	stock     *postgres.StockRepo
	locations *postgres.LocationRepo
	overages  *postgres.CountOverageRepo
	count     *usecases.RunCycleCount
	reconcile *usecases.ReconcileCountOverage
}

type failingOnEvent struct {
	ports.EventPublisher
	name string
}

func (f failingOnEvent) Publish(ctx context.Context, ev shared.DomainEvent) error {
	if ev.EventName() == f.name {
		return errors.New("simulated publish failure")
	}
	return f.EventPublisher.Publish(ctx, ev)
}

func newCountWorld(t *testing.T, failOn string) *countWorld {
	t.Helper()
	pool := outboxDB(t)
	w := &countWorld{
		pool: pool, stock: postgres.NewStockRepo(pool), locations: postgres.NewLocationRepo(pool), overages: postgres.NewCountOverageRepo(pool),
	}
	var publisher ports.EventPublisher = postgres.NewOutboxPublisher(pool, outboundkafka.NewPublisher(nil, postgres.NewReservationRepo(pool)))
	if failOn != "" {
		publisher = failingOnEvent{EventPublisher: publisher, name: failOn}
	}
	clock := &fixedClock{t: overageBase}
	uow := postgres.NewUnitOfWork(pool)
	levels := &usecases.BinLevelEmitter{Ledger: postgres.NewBinLevelLedger(pool), Locations: w.locations, Events: publisher, Clock: clock}
	w.count = &usecases.RunCycleCount{Stock: w.stock, Events: publisher, Clock: clock, UnitOfWork: uow, Levels: levels, Overages: w.overages}
	w.reconcile = &usecases.ReconcileCountOverage{
		Overages: w.overages, Stock: w.stock, Locations: w.locations, Events: publisher, Clock: clock, UnitOfWork: uow, Levels: levels,
		Placement: &usecases.StowStock{Stock: w.stock},
	}
	if err := seedBinForOutboxTest(t, w.locations, pgOverageBin, 20); err != nil {
		t.Fatal(err)
	}
	stow := &usecases.StowStock{Stock: w.stock, Locations: w.locations, Events: publisher, Clock: clock, UnitOfWork: uow}
	if _, err := stow.Execute(context.Background(), "SKU-C", 8, pgOverageBin); err != nil {
		t.Fatalf("stow: %v", err)
	}
	return w
}

func (w *countWorld) occupied(t *testing.T) int {
	t.Helper()
	bin, err := w.locations.FindByID(context.Background(), pgOverageBin)
	if err != nil || bin == nil {
		t.Fatalf("bin: %v %v", bin, err)
	}
	return bin.Occupied().Int()
}

func (w *countWorld) units(t *testing.T) int {
	t.Helper()
	units, err := w.stock.FindByBin(context.Background(), pgOverageBin)
	if err != nil {
		t.Fatal(err)
	}
	return len(units)
}

func TestCountOverage_CountThenApprove_BooksTheUnitAndWritesTheOutbox(t *testing.T) {
	w := newCountWorld(t, "")
	ctx := context.Background()

	res, err := w.count.Execute(ctx, pgOverageBin, 11)
	if err != nil || len(res.Overages) != 1 {
		t.Fatalf("count = %+v %v", res, err)
	}
	if got := countOutbox(t, w.pool, "event_type = 'com.warehouse.wms.inventory-storage.bin.DiscrepancyDetected'"); got != 1 {
		t.Fatalf("DiscrepancyDetected rows = %d, want 1", got)
	}
	if w.units(t) != 1 || w.occupied(t) != 8 {
		t.Fatal("an OPEN overage must not touch stock or occupancy")
	}

	o, err := w.reconcile.Execute(ctx, usecases.ReconcileCountOverageCommand{OverageID: res.Overages[0].ID(), Decision: stock.DecisionApprove, SKU: "SKU-N", Note: "found"})
	if err != nil {
		t.Fatalf("approve: %v", err)
	}
	unit, err := w.stock.FindByID(ctx, o.StockUnitID())
	if err != nil || unit == nil || unit.SKU() != "SKU-N" || unit.Quantity().Int() != 3 || unit.SiteID() != "WH1" || unit.BinID() != pgOverageBin {
		t.Fatalf("booked unit = %+v %v", unit, err)
	}
	if w.occupied(t) != 11 {
		t.Fatalf("occupied = %d, want 11", w.occupied(t))
	}
	stored, _ := w.overages.FindByID(ctx, o.ID())
	if stored.State() != stock.OverageApproved || stored.StockUnitID() != unit.ID() || stored.Version() != 2 {
		t.Fatalf("stored overage = %+v", stored)
	}

	// The facts left through the outbox, in the committed transaction, as real
	// CloudEvents on the integration topic keyed by the bin.
	if got := countOutbox(t, w.pool, "topic = 'warehouse.inventory.events' AND key = convert_to('"+pgOverageBin.String()+"', 'UTF8') AND event_type = 'com.warehouse.wms.inventory-storage.bin.CountOverageReconciled'"); got != 1 {
		t.Fatalf("CountOverageReconciled rows = %d, want 1", got)
	}
	var value []byte
	if err := w.pool.QueryRow(ctx, `SELECT value FROM outbox_events WHERE event_type = 'com.warehouse.wms.inventory-storage.bin.CountOverageReconciled'`).Scan(&value); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"overage_id":"` + o.ID() + `"`, `"stock_unit_id":"` + unit.ID() + `"`, `"decision":"APPROVE"`, `"sku":"SKU-N"`, `"quantity":3`} {
		if !strings.Contains(string(value), want) {
			t.Errorf("CountOverageReconciled payload lacks %s: %s", want, value)
		}
	}
	var level []byte
	if err := w.pool.QueryRow(ctx, `SELECT value FROM outbox_events WHERE event_type = 'com.warehouse.wms.inventory-storage.stock.BinStockLevelChanged' ORDER BY id DESC LIMIT 1`).Scan(&level); err != nil {
		t.Fatalf("no BinStockLevelChanged row: %v", err)
	}
	if !strings.Contains(string(level), `"reason":"COUNT"`) || !strings.Contains(string(level), `"sku":"SKU-N"`) {
		t.Errorf("level event = %s", level)
	}

	// A decided overage is closed, and nothing more is booked.
	if _, err := w.reconcile.Execute(ctx, usecases.ReconcileCountOverageCommand{OverageID: o.ID(), Decision: stock.DecisionApprove, SKU: "SKU-N"}); !errors.Is(err, stock.ErrCountOverageClosed) {
		t.Fatalf("second approval = %v, want ErrCountOverageClosed", err)
	}
	if w.units(t) != 2 || w.occupied(t) != 11 {
		t.Fatalf("a closed overage was booked again: units %d occupied %d", w.units(t), w.occupied(t))
	}
}

func TestCountOverage_FailedPublishRollsTheWholeApprovalBack(t *testing.T) {
	w := newCountWorld(t, "CountOverageReconciled")
	ctx := context.Background()
	res, err := w.count.Execute(ctx, pgOverageBin, 11)
	if err != nil {
		t.Fatal(err)
	}
	units, occupied := w.units(t), w.occupied(t)
	rows := countOutbox(t, w.pool, "true")

	_, err = w.reconcile.Execute(ctx, usecases.ReconcileCountOverageCommand{OverageID: res.Overages[0].ID(), Decision: stock.DecisionApprove, SKU: "SKU-N"})
	if err == nil {
		t.Fatal("a failed publish must fail the approval")
	}
	stored, _ := w.overages.FindByID(ctx, res.Overages[0].ID())
	if stored.State() != stock.OverageOpen || stored.StockUnitID() != "" || stored.Version() != 1 {
		t.Fatalf("the overage was settled although the publish failed: %+v", stored)
	}
	if w.units(t) != units || w.occupied(t) != occupied || countOutbox(t, w.pool, "true") != rows {
		t.Fatalf("a failed approval left traces: units %d->%d occupied %d->%d outbox %d->%d",
			units, w.units(t), occupied, w.occupied(t), rows, countOutbox(t, w.pool, "true"))
	}
}

// Two approvals of the same overage race: exactly one books the unit; the loser
// is told the overage changed (or is already closed) and books nothing.
func TestCountOverage_ConcurrentApprovalsBookOnce(t *testing.T) {
	w := newCountWorld(t, "")
	ctx := context.Background()
	res, err := w.count.Execute(ctx, pgOverageBin, 11)
	if err != nil {
		t.Fatal(err)
	}
	id := res.Overages[0].ID()

	const writers = 4
	var wg sync.WaitGroup
	errs := make([]error, writers)
	for i := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = w.reconcile.Execute(ctx, usecases.ReconcileCountOverageCommand{OverageID: id, Decision: stock.DecisionApprove, SKU: "SKU-N"})
		}()
	}
	wg.Wait()

	won := 0
	for _, err := range errs {
		switch {
		case err == nil:
			won++
		case errors.Is(err, usecases.ErrConcurrentModification), errors.Is(err, stock.ErrCountOverageClosed):
		default:
			t.Errorf("unexpected loser error: %v", err)
		}
	}
	if won != 1 || w.units(t) != 2 || w.occupied(t) != 11 {
		t.Fatalf("winners %d, units %d, occupied %d: want exactly one booking", won, w.units(t), w.occupied(t))
	}
}

func TestCountOverage_BinGoneOrFullLeavesTheOverageOpen(t *testing.T) {
	w := newCountWorld(t, "")
	ctx := context.Background()
	res, _ := w.count.Execute(ctx, pgOverageBin, 11)
	bin, _ := w.locations.FindByID(ctx, pgOverageBin)
	if err := bin.Resize(9); err != nil {
		t.Fatal(err)
	}
	if err := w.locations.Save(ctx, bin); err != nil {
		t.Fatal(err)
	}
	if _, err := w.reconcile.Execute(ctx, usecases.ReconcileCountOverageCommand{OverageID: res.Overages[0].ID(), Decision: stock.DecisionApprove, SKU: "SKU-N"}); !errors.Is(err, location.ErrBinFull) {
		t.Fatalf("err = %v, want ErrBinFull", err)
	}
	if stored, _ := w.overages.FindByID(ctx, res.Overages[0].ID()); stored.State() != stock.OverageOpen || w.units(t) != 1 {
		t.Fatalf("a refused approval changed state: %+v units %d", stored, w.units(t))
	}
}
