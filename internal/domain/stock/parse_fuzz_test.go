package stock

import (
	"errors"
	"slices"
	"testing"
)

// FuzzParseStockValues: every persisted or requested enum value of the stock context
// parses to exactly itself when it is one of the documented names, and is refused with
// its sentinel otherwise; a receiving hold reason is always also a hold reason; a pack
// state reads SEALED_CASE only for that exact string.
func FuzzParseStockValues(f *testing.F) {
	for _, s := range []string{"OPEN", "APPROVE", "QC_PENDING", "DAMAGED", "SCRAP", "SEALED_CASE", "", "open", "REWORK "} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, v string) {
		checkEnum(t, "ParseOverageState", v, []string{"OPEN", "APPROVED", "REJECTED"}, ErrInvalidOverageState, func(v string) (string, error) {
			s, err := ParseOverageState(v)
			return string(s), err
		})
		checkEnum(t, "ParseOverageDecision", v, []string{"APPROVE", "REJECT"}, ErrInvalidOverageDecision, func(v string) (string, error) {
			d, err := ParseOverageDecision(v)
			return string(d), err
		})
		checkEnum(t, "ParseHoldReason", v, []string{"DAMAGED", "QC_PENDING", "SUSPECT", "OTHER"}, ErrInvalidHoldReason, func(v string) (string, error) {
			r, err := ParseHoldReason(v)
			return string(r), err
		})
		checkEnum(t, "ParseReceivingHoldReason", v, []string{"QC_PENDING", "SUSPECT"}, ErrInvalidHoldReason, func(v string) (string, error) {
			r, err := ParseReceivingHoldReason(v)
			return string(r), err
		})
		checkEnum(t, "ParseDisposition", v, []string{"RELEASE", "RETURN_TO_VENDOR", "SCRAP", "REWORK"}, ErrInvalidDisposition, func(v string) (string, error) {
			d, err := ParseDisposition(v)
			return string(d), err
		})
		if _, err := ParseReceivingHoldReason(v); err == nil {
			if _, err := ParseHoldReason(v); err != nil {
				t.Fatalf("receiving hold reason %q is not a hold reason", v)
			}
		}
		if got := ParsePackState(v); (got == PackSealedCase) != (v == "SEALED_CASE") || (got != PackSealedCase && got != PackLoose) {
			t.Fatalf("ParsePackState(%q) = %q", v, got)
		}
	})
}

func checkEnum(t *testing.T, name, v string, known []string, sentinel error, parse func(string) (string, error)) {
	t.Helper()
	got, err := parse(v)
	ok := slices.Contains(known, v)
	if ok != (err == nil) || (ok && got != v) || (!ok && (got != "" || !errors.Is(err, sentinel))) {
		t.Fatalf("%s(%q) = %q, %v", name, v, got, err)
	}
}
