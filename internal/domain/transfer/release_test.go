package transfer_test

import (
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/transfer"
)

var releaseAt = time.Date(2026, 10, 6, 12, 0, 0, 0, time.UTC)

func TestNewRelease_AcceptsTheClosedOutcomeSet(t *testing.T) {
	for _, outcome := range []transfer.ReleaseOutcome{transfer.ReleaseOutcomeReleased, transfer.ReleaseOutcomeAlreadyResolved} {
		r, err := transfer.NewRelease("tr-1", "tl-1", "res-1", shared.SiteID("SITE-A"), shared.SKU("SKU-1"), shared.Quantity(5), outcome, "DAMAGED", releaseAt)
		if err != nil {
			t.Fatalf("NewRelease(%s): %v", outcome, err)
		}
		if r.Outcome() != outcome {
			t.Fatalf("outcome = %s, want %s", r.Outcome(), outcome)
		}
		if r.TransferID() != "tr-1" || r.TransferLineID() != "tl-1" || r.ReservationID() != "res-1" {
			t.Fatalf("release keys = %s/%s/%s", r.TransferID(), r.TransferLineID(), r.ReservationID())
		}
		if r.OriginSiteID() != "SITE-A" || r.SKU() != "SKU-1" || r.Quantity() != 5 || r.Reason() != "DAMAGED" || !r.DecidedAt().Equal(releaseAt) {
			t.Fatalf("release = %s %s %d %q %v", r.OriginSiteID(), r.SKU(), r.Quantity(), r.Reason(), r.DecidedAt())
		}
	}
}

func TestNewRelease_RejectsAnOutcomeOutsideTheSet(t *testing.T) {
	for _, outcome := range []transfer.ReleaseOutcome{"", "PENDING", "released"} {
		if _, err := transfer.NewRelease("tr-1", "tl-1", "res-1", shared.SiteID("SITE-A"), shared.SKU("SKU-1"), shared.Quantity(5), outcome, "d", releaseAt); !errors.Is(err, transfer.ErrInvalidReleaseOutcome) {
			t.Errorf("outcome %q: err = %v, want ErrInvalidReleaseOutcome", outcome, err)
		}
	}
}

// A replay is byte-identical in every field that defines the decision; any
// one field differing is an idempotency conflict.
func TestRelease_IsReplayOf(t *testing.T) {
	r, err := transfer.NewRelease("tr-1", "tl-1", "res-1", shared.SiteID("SITE-A"), shared.SKU("SKU-1"), shared.Quantity(5), transfer.ReleaseOutcomeReleased, "DAMAGED", releaseAt)
	if err != nil {
		t.Fatalf("NewRelease: %v", err)
	}
	if !r.IsReplayOf("tr-1", "tl-1", "res-1", "SITE-A", "SKU-1", 5, "DAMAGED") {
		t.Fatal("the same release command must be a replay")
	}
	different := map[string]func() bool{
		"transfer id":    func() bool { return r.IsReplayOf("tr-2", "tl-1", "res-1", "SITE-A", "SKU-1", 5, "DAMAGED") },
		"line id":        func() bool { return r.IsReplayOf("tr-1", "tl-2", "res-1", "SITE-A", "SKU-1", 5, "DAMAGED") },
		"reservation id": func() bool { return r.IsReplayOf("tr-1", "tl-1", "res-2", "SITE-A", "SKU-1", 5, "DAMAGED") },
		"site":           func() bool { return r.IsReplayOf("tr-1", "tl-1", "res-1", "SITE-B", "SKU-1", 5, "DAMAGED") },
		"sku":            func() bool { return r.IsReplayOf("tr-1", "tl-1", "res-1", "SITE-A", "SKU-2", 5, "DAMAGED") },
		"quantity":       func() bool { return r.IsReplayOf("tr-1", "tl-1", "res-1", "SITE-A", "SKU-1", 6, "DAMAGED") },
		"reason":         func() bool { return r.IsReplayOf("tr-1", "tl-1", "res-1", "SITE-A", "SKU-1", 5, "CANCELLED") },
	}
	for name, isReplay := range different {
		if isReplay() {
			t.Errorf("%s: a different release command must be an idempotency conflict, not a replay", name)
		}
	}
}
