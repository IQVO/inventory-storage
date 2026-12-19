package packaging

import (
	"errors"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared/gs1"
)

var knownLevels = []Level{LevelEach, LevelInner, LevelCase, LevelPallet}

// TestPackLevelActiveProp: a pack level is active exactly on [EffectiveFrom, EffectiveTo),
// an open-ended one from EffectiveFrom on.
func TestPackLevelActiveProp(t *testing.T) {
	base := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	rapid.Check(t, func(t *rapid.T) {
		off := func(label string) time.Time {
			return base.Add(time.Duration(rapid.IntRange(-5, 5).Draw(t, label)) * time.Hour)
		}
		p, err := NewPackLevel("SKU-1", "CASE", "00012345678905", "", 12, off("from"), 1)
		if err != nil {
			t.Fatalf("pack level: %v", err)
		}
		if rapid.Bool().Draw(t, "closed") {
			to := off("to")
			p.EffectiveTo = &to
		}
		at := off("at")
		want := !at.Before(p.EffectiveFrom) && (p.EffectiveTo == nil || at.Before(*p.EffectiveTo))
		if p.Active(at) != want {
			t.Fatalf("Active(%v) on [%v, %v) = %v", at, p.EffectiveFrom, p.EffectiveTo, p.Active(at))
		}
	})
}

// FuzzNewPackLevel: any master-data row either builds a pack level that satisfies the
// documented shape (known level, positive units and version, GTINs that re-parse to
// themselves) or is refused with ErrInvalidPackLevel; it never panics.
func FuzzNewPackLevel(f *testing.F) {
	f.Add("SKU-1", "CASE", "00012345678905", "", 12, int64(1))
	f.Add("SKU-1", "EACH", "12345678905", "00012345678905", 1, int64(3))
	f.Add("", "case", "x", "y", 0, int64(0))
	f.Fuzz(func(t *testing.T, sku, level, gtin, child string, upp int, version int64) {
		p, err := NewPackLevel(sku, level, gtin, child, upp, time.Unix(0, 0), version)
		if err != nil {
			if !errors.Is(err, ErrInvalidPackLevel) {
				t.Fatalf("NewPackLevel error %v is not ErrInvalidPackLevel", err)
			}
			return
		}
		if !slices.Contains(knownLevels, p.Level) || string(p.Level) != level || p.UnitsPerPack < 1 || p.Version < 1 || p.SKU.String() != sku {
			t.Fatalf("accepted pack level out of shape: %+v", p)
		}
		again, err := gs1.ParseGTIN(p.GTIN.String())
		if err != nil || again != p.GTIN {
			t.Fatalf("GTIN %q does not re-parse to itself: %v", p.GTIN, err)
		}
		if p.ChildGTIN != "" {
			if c, err := gs1.ParseGTIN(p.ChildGTIN); err != nil || c.String() != p.ChildGTIN {
				t.Fatalf("child GTIN %q does not re-parse to itself: %v", p.ChildGTIN, err)
			}
		}
	})
}

// TestParseLevelProp: ParseLevel accepts exactly the four levels and returns them as given.
func TestParseLevelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		v := rapid.OneOf(rapid.SampledFrom([]string{"EACH", "INNER", "CASE", "PALLET", "case", "PACK", ""}), rapid.String()).Draw(t, "v")
		l, err := ParseLevel(v)
		known := slices.Contains(knownLevels, Level(v))
		if known != (err == nil) || (known && string(l) != v) || (!known && !errors.Is(err, ErrInvalidPackLevel)) {
			t.Fatalf("ParseLevel(%q) = %q, %v", v, l, err)
		}
	})
}
