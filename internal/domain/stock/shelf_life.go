package stock

import (
	"errors"
	"fmt"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// DateBasis says which printed date rules a product's shelf life
// (product-master's ProductShelfLifeDeclared).
type DateBasis string

// The bases product-master publishes.
const (
	DateBasisExpiry     DateBasis = "EXPIRY"
	DateBasisBestBefore DateBasis = "BEST_BEFORE"
	// DateBasisNone: the product is not date-controlled.
	DateBasisNone DateBasis = "NONE"
)

// maxShelfLifeDays bounds every day count of a rule.
const maxShelfLifeDays = 36500

// ErrInvalidShelfLifeRule marks a rule that breaks product-master's invariants.
var ErrInvalidShelfLifeRule = errors.New("invalid shelf-life rule")

// ShelfLifeRule is this context's local copy of one product's shelf-life rule
// (ADR 0069). product-master owns it.
type ShelfLifeRule struct {
	SKU   shared.SKU
	Basis DateBasis
	// TotalShelfLifeDays is 0 when not given.
	TotalShelfLifeDays int
	MinDaysAtReceipt   int
	MinDaysAtShip      int
	// Version is product-master's Product.version, which orders the updates.
	Version int64
}

// Validate checks 0 <= ship <= receipt <= total (when given), and that a
// product that is not date-controlled has no days at all.
func (r ShelfLifeRule) Validate() error {
	if r.SKU == "" || r.Version < 1 || !r.knownBasis() || !r.daysInOrder() {
		return fmt.Errorf("%w: %+v", ErrInvalidShelfLifeRule, r)
	}
	return nil
}

func (r ShelfLifeRule) knownBasis() bool {
	return r.Basis == DateBasisExpiry || r.Basis == DateBasisBestBefore || r.Basis == DateBasisNone
}

func (r ShelfLifeRule) daysInOrder() bool {
	if r.Basis == DateBasisNone {
		return r.TotalShelfLifeDays == 0 && r.MinDaysAtReceipt == 0 && r.MinDaysAtShip == 0
	}
	return r.MinDaysAtShip >= 0 && r.MinDaysAtShip <= r.MinDaysAtReceipt && r.MinDaysAtReceipt <= maxShelfLifeDays &&
		r.TotalShelfLifeDays >= 0 && r.TotalShelfLifeDays <= maxShelfLifeDays &&
		(r.TotalShelfLifeDays == 0 || r.MinDaysAtReceipt <= r.TotalShelfLifeDays)
}

// ReceivedDates is the lot and the dates read on received goods, as text. Every
// field is optional.
type ReceivedDates struct {
	Lot            string
	Expiry         string
	BestBefore     string
	ProductionDate string
}

// Unusable names the fields that hold text no stock can carry.
func (d ReceivedDates) Unusable() []string {
	var out []string
	if !validLot(d.Lot) {
		out = append(out, "lot")
	}
	for _, f := range []struct{ name, text string }{
		{"expiry", d.Expiry}, {"best_before", d.BestBefore}, {"production_date", d.ProductionDate},
	} {
		if f.text != "" && usableDate(f.text) == "" {
			out = append(out, f.name)
		}
	}
	return out
}

// LotDate is the lot and the date the goods expire on under rule; nil means no
// rule is known for the product. The lot and the date are read separately, so
// unusable text in one does not cost the other.
//
// Under a rule the date is the one of its basis, else the production date plus
// the total shelf life; a product that is not date-controlled has none. Without
// a rule only a printed date can be used, and the earlier one is taken so the
// goods are never thought to live longer than their label says.
func (d ReceivedDates) LotDate(rule *ShelfLifeRule) LotDate {
	out := LotDate{expiresOn: d.expiresOn(rule)}
	if validLot(d.Lot) {
		out.lot = d.Lot
	}
	return out
}

func (d ReceivedDates) expiresOn(rule *ShelfLifeRule) string {
	expiry, bestBefore := usableDate(d.Expiry), usableDate(d.BestBefore)
	if rule == nil {
		if expiry == "" || (bestBefore != "" && bestBefore < expiry) {
			return bestBefore
		}
		return expiry
	}
	var printed string
	switch rule.Basis {
	case DateBasisExpiry:
		printed = expiry
	case DateBasisBestBefore:
		printed = bestBefore
	default:
		return ""
	}
	if printed != "" {
		return printed
	}
	return producedPlus(d.ProductionDate, rule.TotalShelfLifeDays)
}

// producedPlus is the production date plus days, or "" when either is missing
// or the result is not a date the database keeps.
func producedPlus(production string, days int) string {
	if production == "" || days < 1 {
		return ""
	}
	produced, err := parseCalendarDate(production)
	if err != nil {
		return ""
	}
	day := produced.AddDate(0, 0, days)
	if day.Year() > 9999 {
		return ""
	}
	return day.Format(time.DateOnly)
}

// usableDate is the YYYY-MM-DD of text, or "" when it is not a date.
func usableDate(text string) string {
	day, err := parseCalendarDate(text)
	if err != nil {
		return ""
	}
	return day.Format(time.DateOnly)
}
