package product

import (
	"errors"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

var (
	allTags    = []HandlingTag{Hazmat, Fragile, TemperatureSensitive, Oversized, HighValue}
	propTags   = append(slices.Clone(allTags), "Explosive")
	propTemps  = []TemperatureClass{"", Ambient, Chilled, Frozen, "Tepid"}
	propHazard = []DOTHazardClass{0, 1, 3, 9, 10, -1}
)

// classificationErr is the documented rule set of a classification (ADR 0010), checked in
// the documented order: a SKU, at least one tag, only known tags, no duplicates, a
// temperature class exactly when temperature-sensitive, a DOT class (1-9) only on hazmat.
func classificationErr(sku shared.SKU, tags []HandlingTag, temp TemperatureClass, dot DOTHazardClass) error {
	switch {
	case sku == "":
		return shared.ErrEmptySKU
	case len(tags) == 0:
		return ErrNoHandlingTags
	}
	if err := tagsErr(tags); err != nil {
		return err
	}
	if err := temperatureErr(tags, temp); err != nil {
		return err
	}
	switch {
	case dot == 0:
		return nil
	case !slices.Contains(tags, Hazmat):
		return ErrDOTHazardClassNotApplicable
	case dot < 1 || dot > 9:
		return ErrInvalidDOTHazardClass
	}
	return nil
}

func tagsErr(tags []HandlingTag) error {
	for i, tag := range tags {
		if !slices.Contains(allTags, tag) {
			return ErrUnknownHandlingTag
		}
		if slices.Contains(tags[:i], tag) {
			return ErrDuplicateHandlingTag
		}
	}
	return nil
}

func temperatureErr(tags []HandlingTag, temp TemperatureClass) error {
	switch sensitive := slices.Contains(tags, TemperatureSensitive); {
	case sensitive && temp == "":
		return ErrTemperatureClassRequired
	case sensitive && !slices.Contains(propTemps[1:4], temp):
		return ErrUnknownTemperatureClass
	case !sensitive && temp != "":
		return ErrTemperatureClassNotApplicable
	}
	return nil
}

// TestClassificationRulesProp compares New with the rule oracle; an accepted
// classification lists its tags in canonical order, answers HasTag for exactly those,
// does not depend on the order the tags were given in, and rehydrates to itself.
func TestClassificationRulesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		sku := rapid.SampledFrom([]shared.SKU{"", "SKU-1"}).Draw(t, "sku")
		tags := rapid.SliceOfN(rapid.SampledFrom(propTags), 0, 4).Draw(t, "tags")
		temp := rapid.SampledFrom(propTemps).Draw(t, "temp")
		dot := rapid.SampledFrom(propHazard).Draw(t, "dot")
		c, err := New(sku, tags, temp, dot)
		want := classificationErr(sku, tags, temp, dot)
		if want != nil {
			if !errors.Is(err, want) {
				t.Fatalf("New(%q, %v, %q, %d) = %v, want %v", sku, tags, temp, dot, err, want)
			}
			return
		}
		if err != nil {
			t.Fatalf("New(%q, %v, %q, %d): %v", sku, tags, temp, dot, err)
		}
		checkAccepted(t, c, tags)
		reordered, err := New(sku, rapid.Permutation(tags).Draw(t, "perm"), temp, dot)
		back := Rehydrate(c.SKU(), c.HandlingTags(), c.TemperatureClass(), c.DOTHazardClass())
		for _, other := range []*ProductClassification{reordered, back} {
			if err != nil || !slices.Equal(other.HandlingTags(), c.HandlingTags()) || other.TemperatureClass() != temp || other.DOTHazardClass() != dot || other.SKU() != sku {
				t.Fatalf("reordered/rehydrated classification differs: %v %+v vs %+v", err, other, c)
			}
		}
	})
}

// checkAccepted: tags listed in canonical order, HasTag true for exactly the given tags.
func checkAccepted(t *rapid.T, c *ProductClassification, tags []HandlingTag) {
	canonical := make([]HandlingTag, 0, len(tags))
	for _, tag := range allTags {
		if slices.Contains(tags, tag) {
			canonical = append(canonical, tag)
		}
		if c.HasTag(tag) != slices.Contains(tags, tag) {
			t.Fatalf("HasTag(%s) wrong for %v", tag, tags)
		}
	}
	if !slices.Equal(c.HandlingTags(), canonical) || c.IsHazmat() != c.HasTag(Hazmat) || c.IsTemperatureSensitive() != c.HasTag(TemperatureSensitive) {
		t.Fatalf("tags %v, want %v", c.HandlingTags(), canonical)
	}
}

// TestIncompatibleProp: segregation is symmetric, and an unspecified or out-of-range
// class is compatible with everything (fail-open, ADR 0010).
func TestIncompatibleProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := DOTHazardClass(rapid.IntRange(-2, 12).Draw(t, "a"))
		b := DOTHazardClass(rapid.IntRange(-2, 12).Draw(t, "b"))
		if Incompatible(a, b) != Incompatible(b, a) {
			t.Fatalf("Incompatible(%d, %d) not symmetric", a, b)
		}
		if (a < 1 || a > 9 || b < 1 || b > 9) && Incompatible(a, b) {
			t.Fatalf("Incompatible(%d, %d) with a class outside 1..9", a, b)
		}
	})
}

// FuzzParseClassificationValues: the tag and temperature parsers accept exactly the
// documented names, return them unchanged, and refuse the rest with their sentinel.
func FuzzParseClassificationValues(f *testing.F) {
	for _, s := range []string{"Hazmat", "hazmat", "Frozen", "", "HighValue ", "Ambient"} {
		f.Add(s, 3)
	}
	f.Fuzz(func(t *testing.T, v string, n int) {
		tag, err := ParseHandlingTag(v)
		if !parsedAsDocumented(slices.Contains(allTags, HandlingTag(v)), string(tag) == v, err, ErrUnknownHandlingTag) {
			t.Fatalf("ParseHandlingTag(%q) = %q, %v", v, tag, err)
		}
		temp, err := ParseTemperatureClass(v)
		if !parsedAsDocumented(slices.Contains(propTemps[1:4], TemperatureClass(v)), string(temp) == v, err, ErrUnknownTemperatureClass) {
			t.Fatalf("ParseTemperatureClass(%q) = %q, %v", v, temp, err)
		}
		dot, err := ParseDOTHazardClass(n)
		if !parsedAsDocumented(n >= 1 && n <= 9, int(dot) == n, err, ErrInvalidDOTHazardClass) || (err != nil && dot != 0) {
			t.Fatalf("ParseDOTHazardClass(%d) = %d, %v", n, dot, err)
		}
	})
}

// parsedAsDocumented: a known value is accepted unchanged; anything else is refused
// with the sentinel.
func parsedAsDocumented(known, unchanged bool, err, sentinel error) bool {
	if known {
		return err == nil && unchanged
	}
	return errors.Is(err, sentinel)
}
