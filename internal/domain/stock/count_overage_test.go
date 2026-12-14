package stock

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

var (
	overageAt   = time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	overageDone = overageAt.Add(3 * time.Hour)
)

func overageSource(t *testing.T, sku shared.SKU) OverageSource {
	t.Helper()
	return OverageSource{CountID: "cc-1", BinID: "S1-A-Z-1-1-1-1", SKU: sku, OwnerRef: "seller-a", Quantity: mustQty(t, 5)}
}

func newOverage(t *testing.T, sku shared.SKU) *CountOverage {
	t.Helper()
	o, err := NewCountOverage("co-1", overageSource(t, sku), overageAt)
	if err != nil {
		t.Fatalf("NewCountOverage: %v", err)
	}
	return o
}

func TestNewCountOverage_IsOpenWithSource(t *testing.T) {
	o := newOverage(t, "SKU-1")
	if o.State() != OverageOpen || o.ID() != "co-1" || o.CountID() != "cc-1" || o.BinID() != "S1-A-Z-1-1-1-1" {
		t.Fatalf("state %s id %s count %s bin %s", o.State(), o.ID(), o.CountID(), o.BinID())
	}
	if o.SKU() != "SKU-1" || o.OwnerRef() != "seller-a" || o.Quantity().Int() != 5 || !o.DetectedAt().Equal(overageAt) {
		t.Fatalf("source lost: %s %s %d %v", o.SKU(), o.OwnerRef(), o.Quantity().Int(), o.DetectedAt())
	}
	if o.Version() != 1 || o.StockUnitID() != "" || o.Note() != "" || !o.DecidedAt().IsZero() {
		t.Fatalf("fresh overage: version %d unit %q note %q decided %v", o.Version(), o.StockUnitID(), o.Note(), o.DecidedAt())
	}
}

func TestNewCountOverage_RejectsAnIncompleteSource(t *testing.T) {
	cases := map[string]struct {
		id  string
		mut func(*OverageSource)
	}{
		"no id":       {"", func(*OverageSource) {}},
		"no count id": {"co-1", func(s *OverageSource) { s.CountID = "" }},
		"no bin":      {"co-1", func(s *OverageSource) { s.BinID = "" }},
		"zero qty":    {"co-1", func(s *OverageSource) { s.Quantity = 0 }},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			src := overageSource(t, "SKU-1")
			tc.mut(&src)
			if o, err := NewCountOverage(tc.id, src, overageAt); !errors.Is(err, ErrCountOverageSourceRequired) || o != nil {
				t.Fatalf("got %v %v, want ErrCountOverageSourceRequired", o, err)
			}
		})
	}
}

func TestNewCountOverage_AcceptsAnUnidentifiedSKU(t *testing.T) {
	if o, err := NewCountOverage("co-1", overageSource(t, ""), overageAt); err != nil || o.SKU() != "" {
		t.Fatalf("got %v %v: a count without a breakdown records no sku", o, err)
	}
}

func TestNewCountOverage_AcceptsAQuantityOfOne(t *testing.T) {
	src := overageSource(t, "SKU-1")
	src.Quantity = mustQty(t, 1)
	if _, err := NewCountOverage("co-1", src, overageAt); err != nil {
		t.Fatalf("a surplus of one is a surplus: %v", err)
	}
}

func TestParseOverageDecision(t *testing.T) {
	for in, want := range map[string]OverageDecision{"APPROVE": DecisionApprove, "REJECT": DecisionReject} {
		if got, err := ParseOverageDecision(in); err != nil || got != want {
			t.Errorf("%q = %q %v, want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "approve", "MAYBE"} {
		if got, err := ParseOverageDecision(bad); !errors.Is(err, ErrInvalidOverageDecision) || got != "" {
			t.Errorf("%q = %q %v, want ErrInvalidOverageDecision", bad, got, err)
		}
	}
}

func TestParseOverageState(t *testing.T) {
	for in, want := range map[string]OverageState{"OPEN": OverageOpen, "APPROVED": OverageApproved, "REJECTED": OverageRejected} {
		if got, err := ParseOverageState(in); err != nil || got != want {
			t.Errorf("%q = %q %v, want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "open", "CLOSED"} {
		if got, err := ParseOverageState(bad); !errors.Is(err, ErrInvalidOverageState) || got != "" {
			t.Errorf("%q = %q %v, want ErrInvalidOverageState", bad, got, err)
		}
	}
}

func TestResolveSKU(t *testing.T) {
	cases := []struct {
		name       string
		recorded   shared.SKU
		supplied   shared.SKU
		want       shared.SKU
		wantErr    error
		closeFirst bool
	}{
		{name: "recorded sku, none supplied", recorded: "SKU-1", want: "SKU-1"},
		{name: "recorded sku, same supplied", recorded: "SKU-1", supplied: "SKU-1", want: "SKU-1"},
		{name: "recorded sku, other supplied", recorded: "SKU-1", supplied: "SKU-2", wantErr: ErrOverageSKUMismatch},
		{name: "no recorded sku, supplied", supplied: "SKU-2", want: "SKU-2"},
		{name: "no recorded sku, none supplied", wantErr: ErrOverageSKURequired},
		{name: "closed overage", recorded: "SKU-1", supplied: "SKU-1", wantErr: ErrCountOverageClosed, closeFirst: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := newOverage(t, tc.recorded)
			if tc.closeFirst {
				if err := o.Reject("", overageDone); err != nil {
					t.Fatal(err)
				}
			}
			got, err := o.ResolveSKU(tc.supplied)
			if !errors.Is(err, tc.wantErr) || got != tc.want {
				t.Fatalf("got %q %v, want %q %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestApprove_BooksTheUnitAndSettles(t *testing.T) {
	o := newOverage(t, "")
	if err := o.Approve("SKU-9", "su-7", "found behind the rack", overageDone); err != nil {
		t.Fatalf("approve: %v", err)
	}
	if o.State() != OverageApproved || o.SKU() != "SKU-9" || o.StockUnitID() != "su-7" || o.Note() != "found behind the rack" || !o.DecidedAt().Equal(overageDone) {
		t.Fatalf("state %s sku %s unit %s note %q decided %v", o.State(), o.SKU(), o.StockUnitID(), o.Note(), o.DecidedAt())
	}
}

func TestApprove_RecordedSKUStaysWhenNoneSupplied(t *testing.T) {
	o := newOverage(t, "SKU-1")
	if err := o.Approve("", "su-7", "", overageDone); err != nil || o.SKU() != "SKU-1" {
		t.Fatalf("approve = %v, sku %s", err, o.SKU())
	}
}

func TestApprove_Refusals(t *testing.T) {
	t.Run("sku required", func(t *testing.T) {
		o := newOverage(t, "")
		if err := o.Approve("", "su-7", "", overageDone); !errors.Is(err, ErrOverageSKURequired) {
			t.Fatalf("got %v", err)
		}
		assertStillOpen(t, o)
	})
	t.Run("sku mismatch", func(t *testing.T) {
		o := newOverage(t, "SKU-1")
		if err := o.Approve("SKU-2", "su-7", "", overageDone); !errors.Is(err, ErrOverageSKUMismatch) {
			t.Fatalf("got %v", err)
		}
		assertStillOpen(t, o)
	})
	t.Run("note too long", func(t *testing.T) {
		o := newOverage(t, "SKU-1")
		if err := o.Approve("", "su-7", strings.Repeat("x", MaxOverageNote+1), overageDone); !errors.Is(err, ErrOverageNoteTooLong) {
			t.Fatalf("got %v", err)
		}
		assertStillOpen(t, o)
	})
	t.Run("already approved", func(t *testing.T) {
		o := newOverage(t, "SKU-1")
		if err := o.Approve("", "su-7", "", overageDone); err != nil {
			t.Fatal(err)
		}
		if err := o.Approve("", "su-8", "again", overageDone.Add(time.Hour)); !errors.Is(err, ErrCountOverageClosed) {
			t.Fatalf("second approve = %v", err)
		}
		if o.StockUnitID() != "su-7" || !o.DecidedAt().Equal(overageDone) {
			t.Fatalf("a refused second decision changed the first: unit %s decided %v", o.StockUnitID(), o.DecidedAt())
		}
	})
}

func TestReject_SettlesAndBooksNothing(t *testing.T) {
	o := newOverage(t, "SKU-1")
	if err := o.Reject("recount found nothing", overageDone); err != nil {
		t.Fatalf("reject: %v", err)
	}
	if o.State() != OverageRejected || o.Note() != "recount found nothing" || !o.DecidedAt().Equal(overageDone) || o.StockUnitID() != "" {
		t.Fatalf("state %s note %q decided %v unit %q", o.State(), o.Note(), o.DecidedAt(), o.StockUnitID())
	}
}

func TestReject_Refusals(t *testing.T) {
	t.Run("note too long", func(t *testing.T) {
		o := newOverage(t, "")
		if err := o.Reject(strings.Repeat("x", MaxOverageNote+1), overageDone); !errors.Is(err, ErrOverageNoteTooLong) {
			t.Fatalf("got %v", err)
		}
		assertStillOpen(t, o)
	})
	t.Run("already rejected", func(t *testing.T) {
		o := newOverage(t, "")
		if err := o.Reject("no", overageDone); err != nil {
			t.Fatal(err)
		}
		if err := o.Reject("again", overageDone.Add(time.Hour)); !errors.Is(err, ErrCountOverageClosed) {
			t.Fatalf("second reject = %v", err)
		}
		if o.Note() != "no" {
			t.Fatalf("note = %q: a refused decision must not overwrite", o.Note())
		}
	})
	t.Run("already approved", func(t *testing.T) {
		o := newOverage(t, "SKU-1")
		if err := o.Approve("", "su-7", "", overageDone); err != nil {
			t.Fatal(err)
		}
		if err := o.Reject("late", overageDone); !errors.Is(err, ErrCountOverageClosed) || o.State() != OverageApproved {
			t.Fatalf("reject after approve = %v, state %s", err, o.State())
		}
	})
}

func TestNote_BoundaryIsInclusiveAndCountsCharacters(t *testing.T) {
	exact := strings.Repeat("é", MaxOverageNote) // 500 characters, 1000 bytes
	o := newOverage(t, "SKU-1")
	if err := o.Reject(exact, overageDone); err != nil {
		t.Fatalf("a note of exactly %d characters must be accepted: %v", MaxOverageNote, err)
	}
	a := newOverage(t, "SKU-1")
	if err := a.Approve("", "su-1", exact, overageDone); err != nil {
		t.Fatalf("approve with a note of exactly %d characters: %v", MaxOverageNote, err)
	}
}

func TestRehydrateCountOverage_RoundTripsEveryField(t *testing.T) {
	rec := OverageRecord{
		ID: "co-3", Source: overageSource(t, "SKU-3"), State: OverageApproved, DetectedAt: overageAt, DecidedAt: overageDone,
		Note: "ok", StockUnitID: "su-3", Version: 4,
	}
	o := RehydrateCountOverage(rec)
	if o.ID() != "co-3" || o.SKU() != "SKU-3" || o.State() != OverageApproved || !o.DetectedAt().Equal(overageAt) || !o.DecidedAt().Equal(overageDone) ||
		o.Note() != "ok" || o.StockUnitID() != "su-3" || o.Version() != 4 || o.CountID() != "cc-1" || o.Quantity().Int() != 5 || o.OwnerRef() != "seller-a" {
		t.Fatalf("rehydrated %+v", o)
	}
}

func assertStillOpen(t *testing.T, o *CountOverage) {
	t.Helper()
	if o.State() != OverageOpen || o.StockUnitID() != "" || o.Note() != "" || !o.DecidedAt().IsZero() {
		t.Fatalf("a refused decision changed the overage: state %s unit %q note %q decided %v", o.State(), o.StockUnitID(), o.Note(), o.DecidedAt())
	}
}
