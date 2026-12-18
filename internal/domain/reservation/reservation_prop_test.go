package reservation

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// lifecycleModel is the oracle for a Reservation: the status the lifecycle says it must
// be in, advanced by the same rules the aggregate documents.
type lifecycleModel struct {
	r       *Reservation
	status  Status
	created time.Time
	timeout time.Duration
}

// transition applies one resolution (Revoke/Expire): allowed only from ACTIVE, and a
// refused one must be ErrAlreadyResolved and leave the status alone.
func (m *lifecycleModel) transition(t *rapid.T, name string, op func() error, to Status) {
	err := op()
	if m.status != StatusActive {
		if !errors.Is(err, ErrAlreadyResolved) {
			t.Fatalf("%s on %s: got %v, want ErrAlreadyResolved", name, m.status, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("%s on ACTIVE: %v", name, err)
	}
	m.status = to
}

func (m *lifecycleModel) revoke(t *rapid.T) { m.transition(t, "revoke", m.r.Revoke, StatusRevoked) }
func (m *lifecycleModel) expire(t *rapid.T) { m.transition(t, "expire", m.r.Expire, StatusExpired) }

func (m *lifecycleModel) confirm(t *rapid.T) {
	now := m.created.Add(time.Duration(rapid.Int64Range(-10, 7200).Draw(t, "offsetSec")) * time.Second)
	err := m.r.Confirm(now)
	switch {
	case m.status != StatusActive:
		if !errors.Is(err, ErrAlreadyResolved) {
			t.Fatalf("confirm on %s: got %v, want ErrAlreadyResolved", m.status, err)
		}
	case now.After(m.created.Add(m.timeout)):
		if !errors.Is(err, ErrExpired) {
			t.Fatalf("confirm past expiry: got %v, want ErrExpired", err)
		}
	default:
		if err != nil {
			t.Fatalf("confirm on a live ACTIVE reservation: %v", err)
		}
		m.status = StatusConfirmed
	}
}

func (m *lifecycleModel) check(t *rapid.T) {
	if m.r.Status() != m.status {
		t.Fatalf("status %s, model %s", m.r.Status(), m.status)
	}
}

// TestReservationLifecycleProp drives a reservation through random Revoke / Confirm /
// Expire calls and checks the lifecycle against the model: only ACTIVE may transition, a
// resolved reservation never changes again, and a refused transition changes nothing.
func TestReservationLifecycleProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		created := time.Unix(rapid.Int64Range(0, 2_000_000_000).Draw(t, "created"), 0).UTC()
		timeout := time.Duration(rapid.Int64Range(1, 3600).Draw(t, "timeoutSec")) * time.Second
		qty, err := shared.NewQuantity(rapid.IntRange(1, 1000).Draw(t, "qty"))
		if err != nil {
			t.Fatalf("quantity: %v", err)
		}
		r, err := New("r-1", shared.SKU("SKU-1"), qty, "demand-1",
			[]Allocation{{StockUnitID: "u-1", Quantity: qty}}, created, timeout)
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		m := &lifecycleModel{r: r, status: StatusActive, created: created, timeout: timeout}
		t.Repeat(map[string]func(*rapid.T){"revoke": m.revoke, "expire": m.expire, "confirm": m.confirm, "": m.check})
	})
}
