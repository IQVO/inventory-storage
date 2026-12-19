package shared

import (
	"errors"
	"regexp"
	"strings"
	"testing"
	"unicode"

	"pgregory.net/rapid"
)

// TestQuantityArithmeticProp checks Quantity against plain int arithmetic: Add is
// commutative and has 0 as identity, Sub inverts Add, and Sub fails exactly when the
// result would be negative (never wraps, never returns a negative quantity).
func TestQuantityArithmeticProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := Quantity(rapid.IntRange(0, 1<<40).Draw(t, "a"))
		b := Quantity(rapid.IntRange(0, 1<<40).Draw(t, "b"))
		if a.Add(b) != b.Add(a) || a.Add(0) != a {
			t.Fatalf("add laws broken for %d, %d", a, b)
		}
		if back, err := a.Add(b).Sub(b); err != nil || back != a {
			t.Fatalf("(%d+%d)-%d = %d, %v", a, b, b, back, err)
		}
		diff, err := a.Sub(b)
		switch {
		case a.Int() < b.Int():
			if !errors.Is(err, ErrNegativeQuantity) || diff != 0 {
				t.Fatalf("%d-%d = %d, %v; want ErrNegativeQuantity", a, b, diff, err)
			}
		case err != nil || diff.Int() != a.Int()-b.Int():
			t.Fatalf("%d-%d = %d, %v", a, b, diff, err)
		}
		if a.GreaterThan(b) != (a.Int() > b.Int()) {
			t.Fatalf("GreaterThan(%d, %d)", a, b)
		}
	})
}

// TestQuantityConstructorsProp: NewQuantity accepts exactly the non-negative ints and
// NewPositiveQuantity exactly the positive ones; an accepted value round trips.
func TestQuantityConstructorsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		v := rapid.OneOf(rapid.IntRange(-3, 3), rapid.Int()).Draw(t, "v")
		q, err := NewQuantity(v)
		if (err == nil) != (v >= 0) || (err == nil && q.Int() != v) || (err != nil && !errors.Is(err, ErrNegativeQuantity)) {
			t.Fatalf("NewQuantity(%d) = %d, %v", v, q, err)
		}
		p, err := NewPositiveQuantity(v)
		if (err == nil) != (v > 0) || (err == nil && p.Int() != v) || (err != nil && !errors.Is(err, ErrZeroQuantity)) {
			t.Fatalf("NewPositiveQuantity(%d) = %d, %v", v, p, err)
		}
	})
}

var ownerRefShape = regexp.MustCompile(`^[A-Za-z0-9._-]{0,64}$`)

// contractBlank is the reference reading of "blank" for a site id: every rune is
// Unicode white space or the BOM (U+FEFF), the set the contract names.
func contractBlank(v string) bool {
	return strings.TrimFunc(v, func(r rune) bool { return r == '\ufeff' || (unicode.IsSpace(r) && r != '\u0085') }) == ""
}

// checkValueObjects compares each value-object constructor with its documented shape
// and checks that an accepted value round trips through String().
func checkValueObjects(v string) string {
	o, err := NewOwnerRef(v)
	if !accepted(ownerRefShape.MatchString(v), o.String() == v, err, ErrInvalidOwnerRef) || o.IsFleet() != (o == "") {
		return "owner ref"
	}
	if s, err := NewSiteID(v); !accepted(!contractBlank(v), s.String() == v, err, ErrEmptySiteID) {
		return "site id"
	}
	if s, err := NewSKU(v); !accepted(v != "", s.String() == v, err, ErrEmptySKU) {
		return "sku"
	}
	if b, err := NewBinId(v); !accepted(v != "", b.String() == v, err, ErrEmptyBinID) {
		return "bin id"
	}
	return ""
}

// accepted: a value of the documented shape is accepted and round trips; anything
// else is refused with the sentinel.
func accepted(valid, roundTrips bool, err, sentinel error) bool {
	if valid {
		return err == nil && roundTrips
	}
	return errors.Is(err, sentinel)
}

// TestValueObjectsProp runs checkValueObjects on strings near each shape's edges.
func TestValueObjectsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		v := rapid.OneOf(
			rapid.StringMatching(`[A-Za-z0-9._-]{0,66}`),
			rapid.StringMatching(`[ \t\n\x{00a0}\x{2000}-\x{200b}\x{3000}\x{feff}\x{0085}]{0,3}x?`),
			rapid.String(),
		).Draw(t, "v")
		if what := checkValueObjects(v); what != "" {
			t.Fatalf("%s disagrees with its shape for %q", what, v)
		}
	})
}

// FuzzValueObjects: no input makes a value-object constructor panic or disagree with its
// documented shape.
func FuzzValueObjects(f *testing.F) {
	for _, s := range []string{"", "seller-1", " ", "\u00a0", "\u0085", "\ufeff", strings.Repeat("a", 65), "DC1", "é"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, v string) {
		if what := checkValueObjects(v); what != "" {
			t.Fatalf("%s disagrees with its shape for %q", what, v)
		}
	})
}
