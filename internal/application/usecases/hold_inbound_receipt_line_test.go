package usecases_test

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

type receivingHoldWorld struct {
	*heldWorld
	hold *usecases.HoldInboundReceiptLine
}

func newReceivingHoldWorld() *receivingHoldWorld {
	w := newHeldWorld()
	return &receivingHoldWorld{heldWorld: w, hold: &usecases.HoldInboundReceiptLine{
		Hold:            &usecases.HoldStock{Held: w.held, Events: w.env.Events, Clock: w.env.Clock},
		ProcessedEvents: w.processed,
		HeldMetrics:     w.metrics,
	}}
}

func receivingHold(id string, qty int, reason string) usecases.InboundReceiptHold {
	return usecases.InboundReceiptHold{
		EventID: id, ReceiptID: "rcpt-1", ASNNumber: "ASN-1001", LineNo: 1,
		SKU: "SKU-1", Quantity: qty, Reason: reason, OwnerRef: "seller-a",
	}
}

func TestHoldInboundReceiptLine_BooksTheHeldGoodUnitsAsHeldStock(t *testing.T) {
	for _, reason := range []string{"QC_PENDING", "SUSPECT"} {
		t.Run(reason, func(t *testing.T) {
			w := newReceivingHoldWorld()
			out, err := w.hold.Execute(context.Background(), receivingHold("ce-h1", 5, reason))
			if err != nil || out != usecases.LineHeld {
				t.Fatalf("outcome=%s err=%v, want HELD", out, err)
			}
			assertOneReceivingHold(t, w, reason)
		})
	}
}

func assertOneReceivingHold(t *testing.T, w *receivingHoldWorld, reason string) {
	t.Helper()
	units := w.held.All()
	if len(units) != 1 {
		t.Fatalf("held units = %d, want 1", len(units))
	}
	h := units[0]
	if string(h.Reason()) != reason || h.State() != stock.StateHeld || h.Quantity().Int() != 5 ||
		h.ReceiptID() != "rcpt-1" || h.ASNNumber() != "ASN-1001" || h.LineNo() != 1 ||
		h.SKU() != "SKU-1" || h.OwnerRef() != "seller-a" {
		t.Fatalf("held unit = %+v", h)
	}
	if n := w.eventsNamed("StockHeld"); n != 1 {
		t.Fatalf("StockHeld = %d, want 1", n)
	}
	if n := w.eventsNamed("StockReceived"); n != 0 {
		t.Fatalf("StockReceived = %d, want 0: a hold books no new stock", n)
	}
	if w.metrics.units[reason] != 5 || len(w.metrics.units) != 1 {
		t.Fatalf("held gauge = %v, want %s:5 only", w.metrics.units, reason)
	}
}

func TestHoldInboundReceiptLine_RedeliveryHoldsOnce(t *testing.T) {
	w := newReceivingHoldWorld()
	for i := 0; i < 2; i++ {
		if _, err := w.hold.Execute(context.Background(), receivingHold("ce-h1", 5, "QC_PENDING")); err != nil {
			t.Fatal(err)
		}
	}
	out, err := w.hold.Execute(context.Background(), receivingHold("ce-h1", 5, "QC_PENDING"))
	if err != nil || out != usecases.LineDuplicate {
		t.Fatalf("third delivery = %s %v, want DUPLICATE", out, err)
	}
	if len(w.held.All()) != 1 || w.eventsNamed("StockHeld") != 1 || w.metrics.units["QC_PENDING"] != 5 {
		t.Fatalf("held=%d StockHeld=%d gauge=%v, want one hold of 5", len(w.held.All()), w.eventsNamed("StockHeld"), w.metrics.units)
	}
}

func TestHoldInboundReceiptLine_EachHoldIsItsOwnFact(t *testing.T) {
	w := newReceivingHoldWorld()
	for _, id := range []string{"ce-h1", "ce-h2"} {
		if out, err := w.hold.Execute(context.Background(), receivingHold(id, 3, "SUSPECT")); err != nil || out != usecases.LineHeld {
			t.Fatalf("%s = %s %v", id, out, err)
		}
	}
	if len(w.held.All()) != 2 || w.metrics.units["SUSPECT"] != 6 {
		t.Fatalf("held=%d gauge=%v, want two holds summing 6", len(w.held.All()), w.metrics.units)
	}
}

func TestHoldInboundReceiptLine_MalformedHoldsAreDeterministic(t *testing.T) {
	cases := map[string]func(*usecases.InboundReceiptHold){
		"no event id":    func(h *usecases.InboundReceiptHold) { h.EventID = "" },
		"no receipt id":  func(h *usecases.InboundReceiptHold) { h.ReceiptID = "" },
		"no line number": func(h *usecases.InboundReceiptHold) { h.LineNo = 0 },
		"empty sku":      func(h *usecases.InboundReceiptHold) { h.SKU = "" },
		"zero quantity":  func(h *usecases.InboundReceiptHold) { h.Quantity = 0 },
		// held_stock.quantity is INTEGER: a held unit can never hold more.
		"quantity above int32": func(h *usecases.InboundReceiptHold) { h.Quantity = math.MaxInt32 + 1 },
		"damaged reason":       func(h *usecases.InboundReceiptHold) { h.Reason = "DAMAGED" },
		"unknown reason":       func(h *usecases.InboundReceiptHold) { h.Reason = "BROKEN" },
		"invalid owner":        func(h *usecases.InboundReceiptHold) { h.OwnerRef = " " },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			w := newReceivingHoldWorld()
			h := receivingHold("ce-h1", 5, "QC_PENDING")
			mutate(&h)
			out, err := w.hold.Execute(context.Background(), h)
			if !errors.Is(err, usecases.ErrMalformedInboundReceiptHold) || out != "" {
				t.Fatalf("outcome=%q err=%v, want ErrMalformedInboundReceiptHold", out, err)
			}
			if len(w.held.All()) != 0 || len(w.env.Events.Events()) != 0 || len(w.metrics.units) != 0 {
				t.Fatal("a malformed hold must change nothing")
			}
			if claimed, _ := w.processed.Claim(context.Background(), usecases.InboundReceiptHoldConsumerName, "ce-h1"); !claimed {
				t.Fatal("a malformed hold must not claim its id")
			}
		})
	}
}

func TestHoldInboundReceiptLine_FailureRollsBackTheClaim(t *testing.T) {
	w := newReceivingHoldWorld()
	processed := &resettableClaims{}
	w.hold.ProcessedEvents = processed
	w.hold.UnitOfWork = rollbackUnitOfWork{onRollback: processed.reset}
	w.hold.Hold = &usecases.HoldStock{Held: memory.NewHeldStockRepo(), Events: failingEvents{}, Clock: w.env.Clock}
	if _, err := w.hold.Execute(context.Background(), receivingHold("ce-h1", 5, "QC_PENDING")); !errors.Is(err, errFake) {
		t.Fatalf("err = %v, want the publisher's error", err)
	}
	if len(w.metrics.units) != 0 {
		t.Fatalf("gauge moved on a failed attempt: %v", w.metrics.units)
	}
	if claimed, _ := processed.Claim(context.Background(), usecases.InboundReceiptHoldConsumerName, "ce-h1"); !claimed {
		t.Fatal("the claim survived a failed hold: the retry would be a duplicate")
	}
}

func TestHoldInboundReceiptLine_WithoutHoldWiringFails(t *testing.T) {
	w := newReceivingHoldWorld()
	w.hold.Hold = nil
	_, err := w.hold.Execute(context.Background(), receivingHold("ce-h1", 5, "QC_PENDING"))
	if err == nil || errors.Is(err, usecases.ErrMalformedInboundReceiptHold) {
		t.Fatalf("err = %v, want a retryable wiring error", err)
	}
}
