package facilitylayout_test

import (
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/facilitylayout"
)

// UnavailableLookup is what the MCP and A2A processes use: every answer is an
// error, so StowStock's placement check fails closed for a classified SKU.
func TestUnavailableLookup_AlwaysFails(t *testing.T) {
	attrs, err := facilitylayout.UnavailableLookup{}.GetSlotAttributes(t.Context(), "WH1-STOR-AMB-A01-01-01-A")
	if !errors.Is(err, facilitylayout.ErrLookupUnavailable) || attrs.Known {
		t.Fatalf("got %+v %v, want ErrLookupUnavailable and no known attributes", attrs, err)
	}
}
