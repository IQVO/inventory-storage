package http_test

import (
	"net/http"
	"testing"
)

// The loose stow carries an optional ownerRef (ADR 0058): a valid one stows
// the seller's units, an invalid one is refused, none is fleet-owned.
func TestStowStock_TheOptionalOwnerRef(t *testing.T) {
	ts := newTestServer()
	ts.seedBin(t, "A-1-1", 100)
	rec := ts.do(t, http.MethodPost, "/stowages", map[string]any{"sku": "SKU-1", "quantity": 2, "binId": "A-1-1", "ownerRef": "seller-a"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("seller stow: %d %s", rec.Code, rec.Body.String())
	}
	rec = ts.do(t, http.MethodPost, "/stowages", map[string]any{"sku": "SKU-1", "quantity": 2, "binId": "A-1-1", "ownerRef": " "})
	if got := decodeMap(t, rec); rec.Code != http.StatusBadRequest || got["type"] != problemURI+"invalid-owner-ref" {
		t.Fatalf("invalid owner: %d %v, want 400 invalid-owner-ref", rec.Code, got)
	}
	if rec := ts.do(t, http.MethodPost, "/stowages", map[string]any{"sku": "SKU-1", "quantity": 2, "binId": "A-1-1"}); rec.Code != http.StatusCreated {
		t.Fatalf("fleet stow: %d %s", rec.Code, rec.Body.String())
	}
}
