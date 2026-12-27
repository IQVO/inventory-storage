package stock

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

var (
	// ErrInvalidLot: the lot is longer than MaxLotLength characters or holds
	// a control character or a byte that is not UTF-8.
	ErrInvalidLot = errors.New("invalid lot")
	// ErrInvalidExpiresOn: the text is not a calendar date.
	ErrInvalidExpiresOn = errors.New("invalid expires on date")
)

// MaxLotLength is the longest lot, in characters (GS1 AI 10).
const MaxLotLength = 20

// monthOnly is the layout of a date whose day is not given.
const monthOnly = "2006-01"

// LotDate says which lot goods belong to and the calendar date they expire on
// (ADR 0064). Both are optional; the zero value is undated stock. It is a fact
// about the goods: it says nothing about today, so it never reads a clock. The
// name keeps it apart from "expiry", which is a reservation's timeout here.
//
// Two LotDates are equal exactly when both parts are, so == compares them too.
type LotDate struct {
	lot string
	// expiresOn is YYYY-MM-DD, or empty. The text of a four-digit-year date
	// sorts as the date does.
	expiresOn string
}

// NewLotDate builds a LotDate from a lot of at most MaxLotLength characters and
// a YYYY-MM-DD date, either of which may be empty. Day 00 is the last day of
// the month: a GS1 label may leave the day out. inbound-receiving resolves a
// scanned label itself, but passes a typed expiry on as given, so that one can
// still say 00. It returns an error wrapping ErrInvalidLot or
// ErrInvalidExpiresOn for anything else. The lot is kept exactly as given.
func NewLotDate(lot, expiresOn string) (LotDate, error) {
	if !validLot(lot) {
		return LotDate{}, fmt.Errorf("%w: %q (want at most %d characters, none a control character)", ErrInvalidLot, lot, MaxLotLength)
	}
	if expiresOn == "" {
		return LotDate{lot: lot}, nil
	}
	day, err := parseCalendarDate(expiresOn)
	if err != nil {
		return LotDate{}, err
	}
	return LotDate{lot: lot, expiresOn: day.Format(time.DateOnly)}, nil
}

func validLot(lot string) bool {
	return utf8.ValidString(lot) && utf8.RuneCountInString(lot) <= MaxLotLength && !strings.ContainsFunc(lot, unicode.IsControl)
}

// parseCalendarDate reads YYYY-MM-DD, with day 00 as the last day of the month.
// There is no year 0 in the calendar the database keeps.
func parseCalendarDate(text string) (time.Time, error) {
	var day time.Time
	var err error
	if month, dayless := strings.CutSuffix(text, "-00"); dayless {
		day, err = time.Parse(monthOnly, month)
		day = day.AddDate(0, 1, -1)
	} else {
		day, err = time.Parse(time.DateOnly, text)
	}
	if err != nil || day.Year() == 0 {
		return time.Time{}, fmt.Errorf("%w: %q (want YYYY-MM-DD)", ErrInvalidExpiresOn, text)
	}
	return day, nil
}

// Lot is the lot number, or "" when none is recorded.
func (d LotDate) Lot() string { return d.lot }

// ExpiresOn is the expiry date as YYYY-MM-DD, or "" when none is recorded.
func (d LotDate) ExpiresOn() string { return d.expiresOn }

// HasDate reports whether an expiry date is recorded.
func (d LotDate) HasDate() bool { return d.expiresOn != "" }

// IsZero reports whether neither a lot nor a date is recorded.
func (d LotDate) IsZero() bool { return d == LotDate{} }

// Equal reports whether lot and date are both the same. Units of one SKU and
// owner may only be merged when it holds.
func (d LotDate) Equal(other LotDate) bool { return d == other }

// CompareDate orders by expiry date alone, earliest first: -1, 0 or 1. No date
// sorts after every date.
func (d LotDate) CompareDate(other LotDate) int {
	if d.HasDate() && other.HasDate() {
		return strings.Compare(d.expiresOn, other.expiresOn)
	}
	// At most one side has a date, and "" sorts before any: swap the sides.
	return strings.Compare(other.expiresOn, d.expiresOn)
}

// WithLotDate returns u carrying the lot and date of its goods. Repositories
// use it when rehydrating; whoever creates a unit from goods whose lot or date
// is known uses it on the fresh unit.
func (u *StockUnit) WithLotDate(d LotDate) *StockUnit {
	u.lotDate = d
	return u
}

// LotDate is the lot and expiry date of this unit's goods; the zero value is
// undated stock.
func (u *StockUnit) LotDate() LotDate { return u.lotDate }
