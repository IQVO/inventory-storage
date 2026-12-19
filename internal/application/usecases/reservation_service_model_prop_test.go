package usecases_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/inventory-storage/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/kafka"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

const (
	ceTypeReserved = "com.warehouse.wms.inventory-storage.reservation.StockReserved"
	ceTypeRevoked  = "com.warehouse.wms.inventory-storage.reservation.ReservationRevoked"
	modelTimeout   = 30 * time.Minute
)

// ceSeen is one CloudEvent as a consumer reads it off the topic.
type ceSeen struct{ typ, subject string }

// teePublisher records every domain event a use case publishes and what the Kafka
// publisher turns it into on the wire (CloudEvents 1.0, decoded back).
type teePublisher struct {
	enc    *kafka.Publisher
	names  map[string]int
	wire   []ceSeen
	encErr error
}

func (p *teePublisher) Publish(ctx context.Context, ev shared.DomainEvent) error {
	p.names[ev.EventName()]++
	msgs, err := p.enc.Encode(ctx, ev)
	if err != nil {
		p.encErr = err
		return nil
	}
	for _, m := range msgs {
		e, err := cloudevents.Decode(m.Value)
		if err != nil {
			p.encErr = err
			return nil
		}
		p.wire = append(p.wire, ceSeen{typ: e.Type(), subject: e.Subject()})
	}
	return nil
}

// modelRes is the model of one reservation: its demand, quantity, status in storage and
// deadline. Expiry is lazy: a timed-out ACTIVE reservation stays ACTIVE (and keeps its
// stock) until a lookup of it, or of its demand, resolves it.
type modelRes struct {
	demand   string
	qty      int
	status   reservation.Status
	deadline time.Time
}

// serviceHarness drives ReserveStock / RevokeReservation / ConfirmPick over the in-memory
// adapters and predicts results, stock and events with a small model.
type serviceHarness struct {
	ctx     context.Context
	e       env
	pub     *teePublisher
	reserve *usecases.ReserveStock
	revoke  *usecases.RevokeReservation
	confirm *usecases.ConfirmPick
	usable  *usecases.GetUsable

	onHand int
	res    map[string]*modelRes
	ids    []string
	names  map[string]int
	wire   []ceSeen
	replay int
}

func (h *serviceHarness) heldByActive() int {
	n := 0
	for _, r := range h.res {
		if r.status == reservation.StatusActive {
			n += r.qty
		}
	}
	return n
}

// lazyExpire resolves r if it timed out, as every lookup of it does.
func (h *serviceHarness) lazyExpire(r *modelRes) {
	if r.status == reservation.StatusActive && h.e.Clock.Now().After(r.deadline) {
		r.status = reservation.StatusExpired
		h.names["ReservationExpired"]++
	}
}

func (h *serviceHarness) replayOf(demand string, qty int) string {
	for _, id := range h.ids {
		if r := h.res[id]; r.demand == demand {
			h.lazyExpire(r)
		}
	}
	for _, id := range h.ids {
		if r := h.res[id]; r.demand == demand && r.qty == qty && r.status == reservation.StatusActive {
			return id
		}
	}
	return ""
}

func (h *serviceHarness) doReserve(t *rapid.T) {
	demand := rapid.SampledFrom([]string{"order-1", "order-2", "order-3"}).Draw(t, "demand")
	qty := rapid.IntRange(1, 14).Draw(t, "qty")
	replayID := h.replayOf(demand, qty)
	got, err := h.reserve.Execute(h.ctx, "SKU-1", shared.Quantity(qty), demand)
	switch {
	case replayID != "":
		if err != nil || got.ID() != replayID {
			t.Fatalf("replay of (%s, %d): got %v %v, want the same reservation %s", demand, qty, got, err, replayID)
		}
		h.replay++
	case qty > h.onHand-h.heldByActive():
		if !errors.Is(err, usecases.ErrInsufficientUsable) {
			t.Fatalf("reserve %d with %d usable: %v, want ErrInsufficientUsable", qty, h.onHand-h.heldByActive(), err)
		}
	default:
		if err != nil {
			t.Fatalf("reserve %d with %d usable: %v", qty, h.onHand-h.heldByActive(), err)
		}
		if _, dup := h.res[got.ID()]; dup || got.Quantity().Int() != qty || got.Status() != reservation.StatusActive {
			t.Fatalf("new reservation %s qty=%d status=%s (dup id %v)", got.ID(), got.Quantity(), got.Status(), dup)
		}
		h.res[got.ID()] = &modelRes{demand: demand, qty: qty, status: reservation.StatusActive, deadline: h.e.Clock.Now().Add(modelTimeout)}
		h.ids = append(h.ids, got.ID())
		h.names["StockReserved"]++
		h.wire = append(h.wire, ceSeen{typ: ceTypeReserved, subject: got.ID()})
	}
	h.check(t)
}

// pickID draws a known reservation or an unknown id.
func (h *serviceHarness) pickID(t *rapid.T) string {
	return rapid.SampledFrom(append([]string{"res-unknown"}, h.ids...)).Draw(t, "id")
}

// resolve predicts the error of a revoke/confirm of id after its lazy expiry.
func (h *serviceHarness) resolve(id string) (*modelRes, error) {
	r, ok := h.res[id]
	if !ok {
		return nil, usecases.ErrReservationNotFound
	}
	h.lazyExpire(r)
	if r.status != reservation.StatusActive {
		return r, reservation.ErrAlreadyResolved
	}
	return r, nil
}

func (h *serviceHarness) doRevoke(t *rapid.T) {
	id := h.pickID(t)
	r, want := h.resolve(id)
	err := h.revoke.Execute(h.ctx, id)
	if want != nil {
		if !errors.Is(err, want) {
			t.Fatalf("revoke %s: %v, want %v", id, err, want)
		}
	} else {
		if err != nil {
			t.Fatalf("revoke %s: %v", id, err)
		}
		r.status = reservation.StatusRevoked
		h.names["ReservationRevoked"]++
		h.wire = append(h.wire, ceSeen{typ: ceTypeRevoked, subject: id})
	}
	h.check(t)
}

func (h *serviceHarness) doConfirm(t *rapid.T) {
	id := h.pickID(t)
	r, want := h.resolve(id)
	err := h.confirm.Execute(h.ctx, id)
	if want != nil {
		if !errors.Is(err, want) {
			t.Fatalf("confirm %s: %v, want %v", id, err, want)
		}
	} else {
		if err != nil {
			t.Fatalf("confirm %s: %v", id, err)
		}
		r.status = reservation.StatusConfirmed
		h.onHand -= r.qty
		h.names["StockPicked"]++
	}
	h.check(t)
}

func (h *serviceHarness) tick(t *rapid.T) {
	h.e.Clock.Advance(time.Duration(rapid.IntRange(0, 40).Draw(t, "minutes")) * time.Minute)
}

// check compares usable stock, every reservation's stored status, the domain events and
// the CloudEvents on the wire with the model.
func (h *serviceHarness) check(t *rapid.T) {
	u, err := h.usable.Execute(h.ctx, "SKU-1")
	if err != nil || u.Usable.Int() != h.onHand-h.heldByActive() {
		t.Fatalf("usable %d (%v), model %d", u.Usable.Int(), err, h.onHand-h.heldByActive())
	}
	for _, id := range h.ids {
		got, err := h.e.Reservations.FindByID(h.ctx, id)
		if err != nil || got == nil || got.Status() != h.res[id].status {
			t.Fatalf("stored %s: %v %v, model %s", id, got, err, h.res[id].status)
		}
	}
	if h.pub.encErr != nil {
		t.Fatalf("encode: %v", h.pub.encErr)
	}
	if fmt.Sprint(h.pub.names) != fmt.Sprint(h.names) || fmt.Sprint(h.pub.wire) != fmt.Sprint(h.wire) {
		t.Fatalf("events %v wire %v, model %v wire %v", h.pub.names, h.pub.wire, h.names, h.wire)
	}
}

func newServiceHarness(t *rapid.T) *serviceHarness {
	e := newEnv()
	ctx := context.Background()
	stow := &usecases.StowStock{Stock: e.Stock, Locations: e.Locations, Events: e.Events, Clock: e.Clock}
	onHand := 0
	for i, bin := range []string{"A-1-1", "A-1-2"} {
		qty := rapid.IntRange(1, 15).Draw(t, fmt.Sprintf("stow%d", i))
		mustSeedBin(t, e, shared.BinId(bin))
		if _, err := stow.Execute(ctx, "SKU-1", shared.Quantity(qty), shared.BinId(bin)); err != nil {
			t.Fatalf("stow: %v", err)
		}
		onHand += qty
	}
	pub := &teePublisher{enc: kafka.NewPublisher(nil, e.Reservations), names: map[string]int{}}
	return &serviceHarness{
		ctx: ctx, e: e, pub: pub, onHand: onHand, res: map[string]*modelRes{}, names: map[string]int{},
		reserve: &usecases.ReserveStock{Stock: e.Stock, Reservations: e.Reservations, Events: pub, Clock: e.Clock, Timeout: modelTimeout},
		revoke:  &usecases.RevokeReservation{Stock: e.Stock, Reservations: e.Reservations, Events: pub, Clock: e.Clock},
		confirm: &usecases.ConfirmPick{Stock: e.Stock, Locations: e.Locations, Reservations: e.Reservations, Events: pub, Clock: e.Clock},
		usable:  &usecases.GetUsable{Stock: e.Stock},
	}
}

// mustSeedBin registers a roomy bin (the stow use case needs one).
func mustSeedBin(t *rapid.T, e env, id shared.BinId) {
	b, err := location.NewBin(id, 100)
	if err != nil {
		t.Fatalf("bin: %v", err)
	}
	if err := e.Locations.Save(context.Background(), b); err != nil {
		t.Fatalf("save bin: %v", err)
	}
}

func runReservationServiceModel(t *rapid.T, statuses map[reservation.Status]int, replays *int) {
	h := newServiceHarness(t)
	t.Repeat(map[string]func(*rapid.T){
		"reserve": h.doReserve, "revoke": h.doRevoke, "confirm": h.doConfirm, "tick": h.tick, "": h.check,
	})
	for _, r := range h.res {
		statuses[r.status]++
	}
	*replays += h.replay
}

// TestReservationServiceModelProp drives the reservation use cases through random
// reserve / revoke / confirm calls and clock ticks: an idempotent replay returns the same
// reservation and publishes nothing, lazy expiry resolves exactly the timed-out
// reservations it looks at, usable stock and every stored status follow the model, and
// the CloudEvents on the wire (type, subject, count) are the model's.
func TestReservationServiceModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		replays := 0
		runReservationServiceModel(t, map[reservation.Status]int{}, &replays)
	})
}

// TestReservationServiceModelPropCoverage asserts the run reaches replays and every
// reservation status.
func TestReservationServiceModelPropCoverage(t *testing.T) {
	statuses, replays := map[reservation.Status]int{}, 0
	rapid.Check(t, func(t *rapid.T) { runReservationServiceModel(t, statuses, &replays) })
	for _, s := range []reservation.Status{reservation.StatusActive, reservation.StatusConfirmed, reservation.StatusRevoked, reservation.StatusExpired} {
		if statuses[s] == 0 {
			t.Fatalf("no run ended with a %s reservation: %v", s, statuses)
		}
	}
	if replays == 0 {
		t.Fatal("no idempotent replay was exercised")
	}
}
