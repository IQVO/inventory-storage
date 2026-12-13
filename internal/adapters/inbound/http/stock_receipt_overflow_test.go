package http_test

import (
	"context"
	"math"
	"net/http"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

const problemURI = "https://errors.inventory-storage.warehouse-systems.dev/"

// fillStaged leaves the staged row of (sku, owner) one unit below overflow.
func fillStaged(t *testing.T, repo *memory.StagedStockRepo, sku shared.SKU, owner shared.OwnerRef) {
	t.Helper()
	row, err := stock.RehydrateStagedStock(sku, owner, math.MaxInt64-1)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(context.Background(), row); err != nil {
		t.Fatal(err)
	}
}

// A receipt quantity above int32 is a valid receipt: the staged total is a
// BIGINT, so it is staged, never a 500 (found by Schemathesis) and never
// refused (Schemathesis' positive-data check accepts no 422 for it).
func TestReceiveStock_AQuantityAboveInt32IsStaged(t *testing.T) {
	ts := newTestServer()
	rec := ts.do(t, http.MethodPost, "/stock-receipts", map[string]any{"sku": "SKU-1", "quantity": int64(math.MaxInt32) + 1})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("got %d %s, want 202", rec.Code, rec.Body.String())
	}
}

// A receipt that would overflow the staged total is a 409 (state: retryable
// once staged stock is stowed or held), never a 500.
func TestReceiveStock_AReceiptThatWouldOverflowTheStagedTotalIs409(t *testing.T) {
	ts := newTestServer()
	fillStaged(t, ts.staged, "SKU-1", "")
	rec := ts.do(t, http.MethodPost, "/stock-receipts", map[string]any{"sku": "SKU-1", "quantity": 5})
	if got := decodeMap(t, rec); rec.Code != http.StatusConflict || got["type"] != problemURI+"staged-quantity-out-of-range" {
		t.Fatalf("got %d %v, want 409 staged-quantity-out-of-range", rec.Code, got)
	}
}

// A RELEASE whose restage would overflow the staged total is a 409 and the
// unit stays HELD (ADR 0058: the restage goes through the same guarded Receive).
func TestDecideHeldDisposition_AReleaseThatWouldOverflowIs409AndStaysHeld(t *testing.T) {
	hs := newHeldServer()
	id := hs.seed(t, 1, "SKU-1", 5, stock.ReasonDamaged, 0)
	fillStaged(t, hs.staged, "SKU-1", "seller-a")
	rec := hs.do(http.MethodPost, "/held-stock/"+id+"/dispositions", `{"disposition":"RELEASE"}`)
	if got := decodeMap(t, rec); rec.Code != http.StatusConflict || got["type"] != problemURI+"staged-quantity-out-of-range" {
		t.Fatalf("got %d %v, want 409 staged-quantity-out-of-range", rec.Code, got)
	}
	h, err := hs.held.FindByID(context.Background(), id)
	if err != nil || h == nil || h.State() != stock.StateHeld {
		t.Fatalf("held unit after the refused release: %+v, %v; want HELD", h, err)
	}
}
