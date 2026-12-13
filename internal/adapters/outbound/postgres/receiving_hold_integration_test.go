//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/kafka"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// A receiving hold over Postgres (ADR 0058): the inbox claim, the staged row,
// the held unit and the outbox rows (StockHeld, StagedHoldShortfall) commit in
// ONE transaction, and a failure anywhere rolls all of them back.

type receivingHoldDB struct {
	pool    *pgxpool.Pool
	sku     string
	staged  *postgres.StagedStockRepo
	outbox  *postgres.OutboxPublisher
	receive *usecases.ReceiveStock
}

func newReceivingHoldDB(t *testing.T) *receivingHoldDB {
	t.Helper()
	pool := outboxDB(t)
	uow := postgres.NewUnitOfWork(pool)
	outbox := postgres.NewOutboxPublisher(pool, kafka.NewPublisher(nil, postgres.NewReservationRepo(pool)))
	db := &receivingHoldDB{
		pool: pool, sku: fmt.Sprintf("SKU-RH-%d", time.Now().UnixNano()), staged: postgres.NewStagedStockRepo(pool), outbox: outbox,
	}
	db.receive = &usecases.ReceiveStock{Events: outbox, Clock: memory.SystemClock{}, UnitOfWork: uow, Staged: db.staged}
	return db
}

func (db *receivingHoldDB) hold(events ports.EventPublisher) *usecases.HoldInboundReceiptLine {
	uow := postgres.NewUnitOfWork(db.pool)
	return &usecases.HoldInboundReceiptLine{
		Hold:            &usecases.HoldStock{Held: postgres.NewHeldStockRepo(db.pool), Events: events, Clock: memory.SystemClock{}, UnitOfWork: uow},
		ProcessedEvents: postgres.NewProcessedEventRepo(db.pool),
		UnitOfWork:      uow,
		Staged:          db.staged, Events: events, Clock: memory.SystemClock{},
	}
}

func (db *receivingHoldDB) request(id string, qty int) usecases.InboundReceiptHold {
	return usecases.InboundReceiptHold{
		EventID: id, ReceiptID: "rcpt-rh", ASNNumber: "ASN-RH", LineNo: 1, SKU: db.sku, Quantity: qty, Reason: "SUSPECT", OwnerRef: "seller-a",
	}
}

// state reads the four tables the hold writes.
func (db *receivingHoldDB) state(t *testing.T, eventID string) (staged, heldQty, claims int, outboxTypes []string) {
	t.Helper()
	ctx := context.Background()
	if err := db.pool.QueryRow(ctx, `SELECT COALESCE(SUM(quantity), 0) FROM staged_stock WHERE sku = $1 AND owner_ref = 'seller-a'`, db.sku).Scan(&staged); err != nil {
		t.Fatal(err)
	}
	if err := db.pool.QueryRow(ctx, `SELECT COALESCE(SUM(quantity), 0) FROM held_stock WHERE sku = $1`, db.sku).Scan(&heldQty); err != nil {
		t.Fatal(err)
	}
	if err := db.pool.QueryRow(ctx, `SELECT count(*) FROM processed_events WHERE event_id = $1`, eventID).Scan(&claims); err != nil {
		t.Fatal(err)
	}
	rows, err := db.pool.Query(ctx, `SELECT convert_from(value, 'UTF8')::jsonb ->> 'type' FROM outbox_events
		WHERE convert_from(value, 'UTF8')::jsonb -> 'data' ->> 'sku' = $1 ORDER BY 1`, db.sku)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var typ string
		if err := rows.Scan(&typ); err != nil {
			t.Fatal(err)
		}
		outboxTypes = append(outboxTypes, typ)
	}
	return staged, heldQty, claims, outboxTypes
}

func TestReceivingHold_StagedRowHeldUnitClaimAndOutboxCommitTogether(t *testing.T) {
	db := newReceivingHoldDB(t)
	ctx := context.Background()
	if _, err := db.receive.ExecuteFor(ctx, shared.SKU(db.sku), "seller-a", mustQty(t, 2)); err != nil {
		t.Fatal(err)
	}
	id := db.sku + "-ce-1"
	if out, err := db.hold(db.outbox).Execute(ctx, db.request(id, 5)); err != nil || out != usecases.LineHeld {
		t.Fatalf("outcome %s err %v", out, err)
	}
	staged, held, claims, types := db.state(t, id)
	want := fmt.Sprint([]string{
		"com.warehouse.wms.inventory-storage.stock.StagedHoldShortfall",
		"com.warehouse.wms.inventory-storage.stock.StockHeld",
	})
	if staged != 0 || held != 2 || claims != 1 || fmt.Sprint(types) != want {
		t.Fatalf("staged %d held %d claims %d outbox %v; want 0, 2, 1, %s", staged, held, claims, types, want)
	}
}

// failOnShortfall fails the shortfall publish, the LAST write of the hold.
type failOnShortfall struct{ ports.EventPublisher }

var errShortfallPublish = errors.New("outbox unavailable")

func (f failOnShortfall) Publish(ctx context.Context, e shared.DomainEvent) error {
	if _, ok := e.(shared.StagedHoldShortfall); ok {
		return errShortfallPublish
	}
	return f.EventPublisher.Publish(ctx, e)
}

func TestReceivingHold_AFailureRollsBackTheClaimTheStagedRowAndTheHeldUnit(t *testing.T) {
	db := newReceivingHoldDB(t)
	ctx := context.Background()
	if _, err := db.receive.ExecuteFor(ctx, shared.SKU(db.sku), "seller-a", mustQty(t, 2)); err != nil {
		t.Fatal(err)
	}
	id := db.sku + "-ce-2"
	if _, err := db.hold(failOnShortfall{db.outbox}).Execute(ctx, db.request(id, 5)); !errors.Is(err, errShortfallPublish) {
		t.Fatalf("err = %v, want the publish failure", err)
	}
	staged, held, claims, types := db.state(t, id)
	if staged != 2 || held != 0 || claims != 0 || len(types) != 0 {
		t.Fatalf("after rollback: staged %d held %d claims %d outbox %v; want 2, 0, 0, none", staged, held, claims, types)
	}
	// The redelivery is applied in full.
	if out, err := db.hold(db.outbox).Execute(ctx, db.request(id, 5)); err != nil || out != usecases.LineHeld {
		t.Fatalf("redelivery: %s %v", out, err)
	}
	if staged, held, claims, _ := db.state(t, id); staged != 0 || held != 2 || claims != 1 {
		t.Fatalf("after redelivery: staged %d held %d claims %d", staged, held, claims)
	}
}
