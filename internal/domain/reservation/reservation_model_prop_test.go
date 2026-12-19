package reservation

import (
	"errors"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// reservationModel is the oracle for a Reservation: the status enum and the deadline
// createdAt+timeout. Only ACTIVE resolves; CONFIRMED, REVOKED and EXPIRED are terminal; a
// confirm strictly after the deadline is refused with ErrExpired (the deadline itself is
// still live).
type reservationModel struct {
	status   Status
	deadline time.Time
}

type reservationHarness struct {
	r      *Reservation
	m      reservationModel
	lineNo *int
	allocs []Allocation
}

// drawNow draws instants clustered around the deadline, the boundary that matters.
func (h *reservationHarness) drawNow(t *rapid.T) time.Time {
	offset := rapid.OneOf(rapid.Int64Range(-2, 2), rapid.Int64Range(-7200, 7200)).Draw(t, "offsetSec")
	return h.m.deadline.Add(time.Duration(offset) * time.Second)
}

func (h *reservationHarness) expect(t *rapid.T, name string, got, want error, to Status) {
	if want != nil {
		if !errors.Is(got, want) {
			t.Fatalf("%s on %s: got %v, want %v", name, h.m.status, got, want)
		}
	} else {
		if got != nil {
			t.Fatalf("%s on %s: unexpected %v", name, h.m.status, got)
		}
		h.m.status = to
	}
	h.check(t)
}

func (h *reservationHarness) resolvedErr() error {
	if h.m.status != StatusActive {
		return ErrAlreadyResolved
	}
	return nil
}

func (h *reservationHarness) revoke(t *rapid.T) {
	h.expect(t, "revoke", h.r.Revoke(), h.resolvedErr(), StatusRevoked)
}

func (h *reservationHarness) expire(t *rapid.T) {
	h.expect(t, "expire", h.r.Expire(), h.resolvedErr(), StatusExpired)
}

func (h *reservationHarness) confirm(t *rapid.T) {
	now := h.drawNow(t)
	want := h.resolvedErr()
	if want == nil && now.After(h.m.deadline) {
		want = ErrExpired
	}
	h.expect(t, "confirm", h.r.Confirm(now), want, StatusConfirmed)
}

// observe checks IsExpired against the deadline, whatever the status.
func (h *reservationHarness) observe(t *rapid.T) {
	now := h.drawNow(t)
	if got, want := h.r.IsExpired(now), now.After(h.m.deadline); got != want {
		t.Fatalf("IsExpired(%v) = %v, deadline %v", now, got, h.m.deadline)
	}
	if n := h.r.LineNo(); n != nil {
		*n = -1 // a caller writing through the returned pointer must not reach the aggregate
	}
	h.check(t)
}

// check: status and deadline match the model, the immutable fields never change, and
// the persisted row rehydrates to the same reservation.
func (h *reservationHarness) check(t *rapid.T) {
	r := h.r
	if r.Status() != h.m.status || !r.ExpiresAt().Equal(h.m.deadline) {
		t.Fatalf("status %s expires %v, model %+v", r.Status(), r.ExpiresAt(), h.m)
	}
	if !sameLine(r.LineNo(), h.lineNo) || !slices.Equal(r.Allocations(), h.allocs) || r.Version() != 1 || r.OwnerRef() != "seller-1" {
		t.Fatalf("immutable fields changed: line=%v allocs=%v version=%d owner=%q", r.LineNo(), r.Allocations(), r.Version(), r.OwnerRef())
	}
	back := RehydrateForLine(r.ID(), r.SKU(), r.Quantity(), r.DemandRef(), r.LineNo(), r.Allocations(), r.Status(), r.CreatedAt(), r.ExpiresAt(), r.Version()).ForOwner(r.OwnerRef())
	if back.Status() != r.Status() || !sameLine(back.LineNo(), r.LineNo()) || !back.ExpiresAt().Equal(r.ExpiresAt()) ||
		!back.CreatedAt().Equal(r.CreatedAt()) || back.Quantity() != r.Quantity() || back.DemandRef() != r.DemandRef() || back.OwnerRef() != r.OwnerRef() {
		t.Fatalf("rehydrate round trip differs: %+v vs %+v", *back, *r)
	}
}

func sameLine(a, b *int) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func runReservationModel(t *rapid.T, cov *modelCoverage) {
	created := time.Unix(rapid.Int64Range(0, 2_000_000_000).Draw(t, "created"), 0).UTC()
	timeout := time.Duration(rapid.Int64Range(1, 3600).Draw(t, "timeoutSec")) * time.Second
	qty := shared.Quantity(rapid.IntRange(1, 1000).Draw(t, "qty"))
	var lineNo *int
	if rapid.Bool().Draw(t, "hasLine") {
		n := rapid.SampledFrom([]int{1, 2, MaxLineNo}).Draw(t, "lineNo")
		lineNo = &n
	}
	allocs := []Allocation{{StockUnitID: "u-1", BinID: "A-1-1", Quantity: qty}}
	r, err := NewForLine("r-1", "SKU-1", qty, "demand-1", lineNo, allocs, created, timeout)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	r.ForOwner("seller-1")
	h := &reservationHarness{r: r, m: reservationModel{status: StatusActive, deadline: created.Add(timeout)}, lineNo: lineNo, allocs: allocs}
	cov.repeat(t, map[string]func(*rapid.T){"revoke": h.revoke, "expire": h.expire, "confirm": h.confirm, "observe": h.observe},
		h.check, func() string { return string(h.m.status) })
}

// TestReservationLifecycleProp drives a reservation through random Revoke / Confirm /
// Expire / IsExpired calls and checks them against the model: only ACTIVE transitions, a
// resolved reservation never changes again, a refused transition changes nothing.
func TestReservationLifecycleProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runReservationModel(t, nil) })
}

// TestReservationLifecyclePropCoverage asserts every command ran and every terminal
// status was reached.
func TestReservationLifecyclePropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runReservationModel(t, cov) })
	cov.require(t, string(StatusConfirmed), string(StatusRevoked), string(StatusExpired))
}
