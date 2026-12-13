package usecases_test

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// A ReceiptLineReceived above 2147483647 can never be booked: a Damaged line
// becomes a held unit (held_stock.quantity is INTEGER) and a Good line adds to
// receipt_line_bookings.booked_eaches (INTEGER). A retry can never succeed,
// so the line is malformed and committed past, like a ReceiptLineHeld above
// int32 (ADR 0058).
func TestBookInboundReceiptLine_ADamagedLineAboveInt32IsMalformed(t *testing.T) {
	w := newHeldWorld()
	_, err := w.book.Execute(context.Background(), damagedLine("ce-big", math.MaxInt32+1))
	if !errors.Is(err, usecases.ErrMalformedInboundReceiptLine) {
		t.Fatalf("err = %v, want ErrMalformedInboundReceiptLine", err)
	}
}

func TestBookInboundReceiptLine_AGoodLineAboveInt32IsMalformed(t *testing.T) {
	w := newHeldWorld()
	_, err := w.book.Execute(context.Background(), goodLine("ce-big-good", math.MaxInt32+1))
	if !errors.Is(err, usecases.ErrMalformedInboundReceiptLine) {
		t.Fatalf("err = %v, want ErrMalformedInboundReceiptLine", err)
	}
}
