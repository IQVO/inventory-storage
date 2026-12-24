package relocation

import (
	"errors"
	"slices"
	"testing"
	"unicode/utf8"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// FuzzNewRelocationSpec: any relocation request either builds a relocation that keeps
// the spec it was given, or is refused with one of the documented errors; ParseReason
// accepts exactly SLOTTING, CONSOLIDATION and MANUAL (REPLENISHMENT is internal only).
func FuzzNewRelocationSpec(f *testing.F) {
	f.Add("rel-1", "WH1", "SKU-1", string(fromCode), string(toCode), 5, "SLOTTING", "plan-7")
	f.Add(" ", "", "", "A", "A", 0, "REPLENISHMENT", "")
	f.Add("rel-2", "WH1", "SKU-1", "A", "B", -1, "slotting", "\xff")
	f.Fuzz(func(t *testing.T, id, site, sku, from, to string, qty int, reason, ref string) {
		r, err := ParseReason(reason)
		if public := slices.Contains([]string{"SLOTTING", "CONSOLIDATION", "MANUAL"}, reason); public != (err == nil) || (public && string(r) != reason) || (!public && !errors.Is(err, ErrUnknownReason)) {
			t.Fatalf("ParseReason(%q) = %q, %v", reason, r, err)
		}
		spec := Spec{ID: id, SiteID: shared.SiteID(site), SKU: shared.SKU(sku), FromBin: shared.BinId(from), ToBin: shared.BinId(to), Quantity: shared.Quantity(qty), Reason: Reason(reason), SourceRef: ref}
		rel, err := New(spec)
		if err != nil {
			documented := []error{ErrEmptyID, shared.ErrEmptySiteID, shared.ErrEmptySKU, shared.ErrEmptyBinID, ErrSameBin, shared.ErrZeroQuantity, ErrUnknownReason, ErrSourceRefTooLong}
			if !slices.ContainsFunc(documented, func(e error) bool { return errors.Is(err, e) }) {
				t.Fatalf("New(%+v): undocumented error %v", spec, err)
			}
			return
		}
		if rel.spec != spec || from == to || qty <= 0 || utf8.RuneCountInString(ref) > MaxSourceRefLength || len(rel.Legs()) != 0 || rel.DestinationStockUnitID() != "" {
			t.Fatalf("accepted relocation out of shape: %+v", rel)
		}
	})
}
