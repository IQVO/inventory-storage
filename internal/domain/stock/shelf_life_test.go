package stock

import (
	"errors"
	"reflect"
	"testing"
)

func TestShelfLifeRuleValidate(t *testing.T) {
	ok := []ShelfLifeRule{
		{Basis: DateBasisExpiry, Version: 1},
		{Basis: DateBasisBestBefore, TotalShelfLifeDays: 36500, MinDaysAtReceipt: 36500, MinDaysAtShip: 36500, Version: 1},
		{Basis: DateBasisExpiry, MinDaysAtReceipt: 36500, Version: 2},
		{Basis: DateBasisExpiry, TotalShelfLifeDays: 1, MinDaysAtReceipt: 1, MinDaysAtShip: 1, Version: 1},
		{Basis: DateBasisNone, Version: 1},
	}
	for _, r := range ok {
		r.SKU = "SKU-1"
		if err := r.Validate(); err != nil {
			t.Errorf("%+v: %v", r, err)
		}
	}
	bad := map[string]ShelfLifeRule{
		"no sku":              {Basis: DateBasisExpiry, Version: 1},
		"unknown basis":       {SKU: "S", Basis: "SOON", Version: 1},
		"no version":          {SKU: "S", Basis: DateBasisExpiry},
		"negative total":      {SKU: "S", Basis: DateBasisExpiry, TotalShelfLifeDays: -1, Version: 1},
		"total too large":     {SKU: "S", Basis: DateBasisExpiry, TotalShelfLifeDays: 36501, Version: 1},
		"negative ship":       {SKU: "S", Basis: DateBasisExpiry, MinDaysAtShip: -1, Version: 1},
		"ship above receipt":  {SKU: "S", Basis: DateBasisExpiry, MinDaysAtReceipt: 1, MinDaysAtShip: 2, Version: 1},
		"receipt too large":   {SKU: "S", Basis: DateBasisExpiry, MinDaysAtReceipt: 36501, Version: 1},
		"receipt above total": {SKU: "S", Basis: DateBasisExpiry, TotalShelfLifeDays: 5, MinDaysAtReceipt: 6, Version: 1},
		"none with a total":   {SKU: "S", Basis: DateBasisNone, TotalShelfLifeDays: 1, Version: 1},
		"none with a minimum": {SKU: "S", Basis: DateBasisNone, MinDaysAtReceipt: 1, Version: 1},
	}
	for name, r := range bad {
		if err := r.Validate(); !errors.Is(err, ErrInvalidShelfLifeRule) {
			t.Errorf("%s: %v, want ErrInvalidShelfLifeRule", name, err)
		}
	}
}

func TestReceivedDatesLotDate(t *testing.T) {
	expiry := &ShelfLifeRule{Basis: DateBasisExpiry, TotalShelfLifeDays: 10}
	best := &ShelfLifeRule{Basis: DateBasisBestBefore, TotalShelfLifeDays: 10}
	noTotal := &ShelfLifeRule{Basis: DateBasisExpiry}
	none := &ShelfLifeRule{Basis: DateBasisNone}
	both := ReceivedDates{Lot: "L1", Expiry: "2027-03-10", BestBefore: "2027-02-10", ProductionDate: "2027-01-01"}
	for name, c := range map[string]struct {
		in        ReceivedDates
		rule      *ShelfLifeRule
		lot, date string
	}{
		"expiry basis":                      {both, expiry, "L1", "2027-03-10"},
		"best before basis":                 {both, best, "L1", "2027-02-10"},
		"no basis date: production + total": {ReceivedDates{BestBefore: "2027-02-10", ProductionDate: "2027-01-01"}, expiry, "", "2027-01-11"},
		"best before basis ignores expiry":  {ReceivedDates{Expiry: "2027-03-10", ProductionDate: "2027-12-31"}, best, "", "2028-01-10"},
		"production without a total":        {ReceivedDates{Lot: "L1", ProductionDate: "2027-01-01"}, noTotal, "L1", ""},
		"past the calendar":                 {ReceivedDates{ProductionDate: "9999-12-31"}, expiry, "", ""},
		"not date controlled":               {both, none, "L1", ""},
		"no rule known: the earlier date":   {both, nil, "L1", "2027-02-10"},
		"no rule known: expiry only":        {ReceivedDates{Expiry: "2027-03-10"}, nil, "", "2027-03-10"},
		"no rule known: best before only":   {ReceivedDates{BestBefore: "2027-02-10"}, nil, "", "2027-02-10"},
		"no rule known: production only":    {ReceivedDates{ProductionDate: "2027-01-01"}, nil, "", ""},
		"day 00":                            {ReceivedDates{Expiry: "2027-02-00"}, expiry, "", "2027-02-28"},
		"bad date keeps the lot":            {ReceivedDates{Lot: "L1", Expiry: "soon"}, expiry, "L1", ""},
		"bad lot keeps the date":            {ReceivedDates{Lot: "123456789012345678901", Expiry: "2027-03-10"}, expiry, "", "2027-03-10"},
		"nothing":                           {ReceivedDates{}, expiry, "", ""},
	} {
		got := c.in.LotDate(c.rule)
		if got.Lot() != c.lot || got.ExpiresOn() != c.date {
			t.Errorf("%s: lot %q date %q, want %q %q", name, got.Lot(), got.ExpiresOn(), c.lot, c.date)
		}
	}
}

func TestReceivedDatesUnusable(t *testing.T) {
	if got := (ReceivedDates{Lot: "L", Expiry: "2027-01-01"}).Unusable(); got != nil {
		t.Fatalf("usable: %v", got)
	}
	got := ReceivedDates{Lot: "123456789012345678901", Expiry: "a", BestBefore: "b", ProductionDate: "c"}.Unusable()
	want := []string{"lot", "expiry", "best_before", "production_date"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}
