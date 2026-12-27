package stock

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

func mustLotDate(t *testing.T, lot, expiresOn string) LotDate {
	t.Helper()
	d, err := NewLotDate(lot, expiresOn)
	if err != nil {
		t.Fatalf("NewLotDate(%q, %q): %v", lot, expiresOn, err)
	}
	return d
}

func TestNewLotDate_Accepts(t *testing.T) {
	cases := []struct{ name, lot, date, wantDate string }{
		{"nothing", "", "", ""},
		{"lot only", "L-1", "", ""},
		{"date only", "", "2027-03-15", "2027-03-15"},
		{"both", "L-1", "2027-03-15", "2027-03-15"},
		{"20 characters", strings.Repeat("L", 20), "", ""},
		{"20 characters of several bytes", strings.Repeat("é", 20), "", ""},
		{"first year", "", "0001-01-01", "0001-01-01"},
		{"last day of the calendar", "", "9999-12-31", "9999-12-31"},
		{"29 February of a leap year", "", "2028-02-29", "2028-02-29"},
		{"day 00 of a 31 day month", "", "2027-03-00", "2027-03-31"},
		{"day 00 of a 30 day month", "", "2027-04-00", "2027-04-30"},
		{"day 00 of December", "", "2027-12-00", "2027-12-31"},
		{"day 00 of February", "", "2027-02-00", "2027-02-28"},
		{"day 00 of a leap February", "", "2028-02-00", "2028-02-29"},
		{"day 00 of a century February", "", "2100-02-00", "2100-02-28"},
		{"day 00 of a leap century February", "", "2000-02-00", "2000-02-29"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := mustLotDate(t, c.lot, c.date)
			if d.Lot() != c.lot || d.ExpiresOn() != c.wantDate {
				t.Fatalf("got lot %q date %q, want %q %q", d.Lot(), d.ExpiresOn(), c.lot, c.wantDate)
			}
			if d.IsZero() != (c.lot == "" && c.date == "") || d.HasDate() != (c.date != "") {
				t.Fatalf("IsZero=%v HasDate=%v", d.IsZero(), d.HasDate())
			}
		})
	}
}

func TestNewLotDate_Refuses(t *testing.T) {
	cases := []struct {
		name, lot, date string
		want            error
	}{
		{"lot of 21 characters", strings.Repeat("L", 21), "", ErrInvalidLot},
		{"lot with a NUL", "L\x001", "", ErrInvalidLot},
		{"lot with a line break", "L\n1", "", ErrInvalidLot},
		{"lot that is not UTF-8", "L\xff", "", ErrInvalidLot},
		{"29 February of a common year", "", "2027-02-29", ErrInvalidExpiresOn},
		{"day 32", "", "2027-01-32", ErrInvalidExpiresOn},
		{"month 13", "", "2027-13-01", ErrInvalidExpiresOn},
		{"month 00", "", "2027-00-10", ErrInvalidExpiresOn},
		{"month and day 00", "", "2027-00-00", ErrInvalidExpiresOn},
		{"month 13 day 00", "", "2027-13-00", ErrInvalidExpiresOn},
		{"year 0", "", "0000-01-01", ErrInvalidExpiresOn},
		{"year 0 day 00", "", "0000-12-00", ErrInvalidExpiresOn},
		{"no day", "", "2027-03", ErrInvalidExpiresOn},
		{"one digit month", "", "2027-3-15", ErrInvalidExpiresOn},
		{"GS1 six digits", "", "270315", ErrInvalidExpiresOn},
		{"an instant", "", "2027-03-15T00:00:00Z", ErrInvalidExpiresOn},
		{"surrounding space", "", " 2027-03-15", ErrInvalidExpiresOn},
		{"words", "", "never", ErrInvalidExpiresOn},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d, err := NewLotDate(c.lot, c.date)
			if !errors.Is(err, c.want) || !d.IsZero() {
				t.Fatalf("got %+v, %v, want the zero value and %v", d, err, c.want)
			}
		})
	}
}

func TestLotDate_Equal(t *testing.T) {
	base := mustLotDate(t, "L-1", "2027-03-31")
	cases := []struct {
		name  string
		other LotDate
		want  bool
	}{
		{"same", mustLotDate(t, "L-1", "2027-03-31"), true},
		{"same date written as day 00", mustLotDate(t, "L-1", "2027-03-00"), true},
		{"other lot", mustLotDate(t, "L-2", "2027-03-31"), false},
		{"other date", mustLotDate(t, "L-1", "2027-03-30"), false},
		{"lot only", mustLotDate(t, "L-1", ""), false},
		{"undated", LotDate{}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if base.Equal(c.other) != c.want || c.other.Equal(base) != c.want {
				t.Fatalf("Equal(%+v) != %v", c.other, c.want)
			}
		})
	}
}

func TestLotDate_CompareDate(t *testing.T) {
	early, late := mustLotDate(t, "Z", "2027-03-31"), mustLotDate(t, "A", "2027-04-01")
	lotOnly := mustLotDate(t, "L-1", "")
	cases := []struct {
		name string
		a, b LotDate
		want int
	}{
		{"earlier date first, whatever the lot", early, late, -1},
		{"later date last", late, early, 1},
		{"same date, other lot", early, mustLotDate(t, "B", "2027-03-31"), 0},
		{"no date sorts after a date", lotOnly, early, 1},
		{"a date sorts before no date", early, lotOnly, -1},
		{"no date on either side", lotOnly, LotDate{}, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.a.CompareDate(c.b); got != c.want {
				t.Fatalf("CompareDate = %d, want %d", got, c.want)
			}
		})
	}
}

// daysIn is the test's own calendar: it never asks package time.
func daysIn(year, month int) int {
	switch month {
	case 4, 6, 9, 11:
		return 30
	case 2:
		if year%4 == 0 && (year%100 != 0 || year%400 == 0) {
			return 29
		}
		return 28
	}
	return 31
}

// TestLotDateCalendarProp: for any year, month and day 0..32 the constructor
// agrees with a hand-written Gregorian calendar, day 00 is the last day of its
// month, and the canonical text parses back to an equal value.
func TestLotDateCalendarProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		year := rapid.OneOf(rapid.IntRange(1, 9999), rapid.SampledFrom([]int{1900, 2000, 2024, 2027, 2028, 2100})).Draw(t, "year")
		month := rapid.IntRange(0, 13).Draw(t, "month")
		day := rapid.OneOf(rapid.IntRange(0, 32), rapid.SampledFrom([]int{0, 28, 29, 30, 31})).Draw(t, "day")
		text := fmt.Sprintf("%04d-%02d-%02d", year, month, day)
		d, err := NewLotDate("", text)
		if month < 1 || month > 12 || day > daysIn(year, month) {
			if !errors.Is(err, ErrInvalidExpiresOn) {
				t.Fatalf("%s: got %+v, %v, want ErrInvalidExpiresOn", text, d, err)
			}
			return
		}
		if day == 0 {
			day = daysIn(year, month)
		}
		if want := fmt.Sprintf("%04d-%02d-%02d", year, month, day); err != nil || d.ExpiresOn() != want {
			t.Fatalf("%s: got %q, %v, want %q", text, d.ExpiresOn(), err, want)
		}
		if back, err := NewLotDate("", d.ExpiresOn()); err != nil || !back.Equal(d) {
			t.Fatalf("%s: canonical text does not parse back: %+v, %v", text, back, err)
		}
	})
}

// FuzzNewLotDate: any two strings are either refused with a named error and the
// zero value, or give a value whose text is a real calendar date and parses
// back to an equal value.
func FuzzNewLotDate(f *testing.F) {
	for _, s := range [][2]string{
		{"", ""}, {"L-1", "2027-03-15"}, {"", "2028-02-29"}, {"", "2027-02-29"}, {"", "2027-02-00"},
		{"", "0000-01-00"}, {"L\x00", ""}, {"123456789012345678901", "2027-12-00"}, {"", "270315"},
	} {
		f.Add(s[0], s[1])
	}
	f.Fuzz(func(t *testing.T, lot, date string) {
		d, err := NewLotDate(lot, date)
		if err != nil {
			if !d.IsZero() || (!errors.Is(err, ErrInvalidLot) && !errors.Is(err, ErrInvalidExpiresOn)) {
				t.Fatalf("NewLotDate(%q, %q) = %+v, %v", lot, date, d, err)
			}
			return
		}
		if d.Lot() != lot || d.HasDate() != (date != "") {
			t.Fatalf("NewLotDate(%q, %q) = %+v", lot, date, d)
		}
		if d.HasDate() {
			if _, err := time.Parse(time.DateOnly, d.ExpiresOn()); err != nil {
				t.Fatalf("accepted %q as %q: %v", date, d.ExpiresOn(), err)
			}
		}
		if back, err := NewLotDate(d.Lot(), d.ExpiresOn()); err != nil || !back.Equal(d) {
			t.Fatalf("round trip of %+v: %+v, %v", d, back, err)
		}
	})
}

func TestStockUnit_LotDate(t *testing.T) {
	u, err := NewLooseUnit("u1", "SKU-1", "A-1-1", 10, "site-1", "owner-1")
	if err != nil {
		t.Fatal(err)
	}
	if !u.LotDate().IsZero() {
		t.Fatalf("a new unit has lot date %+v, want none", u.LotDate())
	}
	d := mustLotDate(t, "L-1", "2027-03-15")
	if got := u.WithLotDate(d); got != u || !u.LotDate().Equal(d) {
		t.Fatalf("WithLotDate: same unit %v, lot date %+v", got == u, u.LotDate())
	}
	if u.Quantity() != 10 || u.Usable() != 10 || u.State() != StateAvailable || !u.ReservableBy("owner-1") {
		t.Fatalf("the lot date changed what can be reserved: %+v", u)
	}
}

func TestStockUnit_SplitOffUnlocated_KeepsTheLotDate(t *testing.T) {
	d := mustLotDate(t, "L-1", "2027-03-15")
	u := toteUnitReserved(t, 0).WithLotDate(d)
	lost, _, err := u.SplitOffUnlocated("u2", 3)
	if err != nil {
		t.Fatal(err)
	}
	if !lost.LotDate().Equal(d) || !u.LotDate().Equal(d) {
		t.Fatalf("lost %+v, kept %+v, want both %+v", lost.LotDate(), u.LotDate(), d)
	}
}
