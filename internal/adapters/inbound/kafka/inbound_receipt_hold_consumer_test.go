package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

const typeHoldForTest = "com.warehouse.wms.inbound-receiving.receipt.ReceiptLineHeld"

// holdRecorder records the receiving holds handed to the use case.
type holdRecorder struct {
	got []usecases.InboundReceiptHold
	err error
}

func (r *holdRecorder) Execute(_ context.Context, h usecases.InboundReceiptHold) (usecases.BookOutcome, error) {
	r.got = append(r.got, h)
	return usecases.LineHeld, r.err
}

func holdConsumer(rec *holdRecorder) *InboundReceiptConsumer {
	return &InboundReceiptConsumer{Hold: rec, Logger: quietLogger()}
}

// pinnedHoldExample is the ReceiptLineHeld example of the pinned producer
// spec, so the decode is checked against the contract, not a hand-made map.
func pinnedHoldExample(t *testing.T) map[string]any {
	t.Helper()
	doc := loadPinnedSpec(t, "testdata/inbound-receiving.asyncapi.yaml")
	m, ok := doc.Components.Messages["ReceiptLineHeld"]
	if !ok || len(m.Examples) == 0 {
		t.Fatal("pinned spec has no ReceiptLineHeld example")
	}
	data, ok := m.Examples[0].Payload["data"].(map[string]any)
	if !ok {
		t.Fatal("ReceiptLineHeld example has no data")
	}
	data["owner_ref"] = "seller-a"
	data["future_field"] = "ignored"
	return data
}

func TestInboundReceiptConsumer_HoldIsDecodedFromThePinnedExample(t *testing.T) {
	rec := &holdRecorder{}
	msg := receiptMsg(0, receiptCE(t, "ce-hold-1", typeHoldForTest, pinnedHoldExample(t)))
	if err := holdConsumer(rec).Handle(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	want := usecases.InboundReceiptHold{
		EventID: "ce-hold-1", ReceiptID: "rcpt-223e4567-e89b-12d3-a456-426614174000", ASNNumber: "ASN-1001",
		LineNo: 1, SKU: "SKU-1", Quantity: 5, Reason: "QC_PENDING", OwnerRef: "seller-a",
	}
	if len(rec.got) != 1 || rec.got[0] != want {
		t.Fatalf("decoded = %+v, want %+v", rec.got, want)
	}
}

func TestInboundReceiptConsumer_HoldErrors(t *testing.T) {
	msg := receiptMsg(0, receiptCE(t, "ce-hold-1", typeHoldForTest, pinnedHoldExample(t)))

	if err := holdConsumer(&holdRecorder{err: errors.New("db is down")}).Handle(context.Background(), msg); err == nil {
		t.Fatal("a transient failure must be returned for retry")
	}
	malformed := &holdRecorder{err: usecases.ErrMalformedInboundReceiptHold}
	if err := holdConsumer(malformed).Handle(context.Background(), msg); err != nil {
		t.Fatalf("a malformed hold must be skipped, got %v", err)
	}
	undecodable := receiptMsg(1, receiptCE(t, "ce-2", typeHoldForTest, map[string]any{"quantity": "five"}))
	rec := &holdRecorder{}
	if err := holdConsumer(rec).Handle(context.Background(), undecodable); err != nil || len(rec.got) != 0 {
		t.Fatalf("an undecodable payload must be skipped: err %v, handled %d", err, len(rec.got))
	}
}

func TestInboundReceiptConsumer_HoldWithoutAHolderIsRetried(t *testing.T) {
	msg := receiptMsg(0, receiptCE(t, "ce-hold-1", typeHoldForTest, pinnedHoldExample(t)))
	if err := (&InboundReceiptConsumer{Logger: quietLogger()}).Handle(context.Background(), msg); err == nil {
		t.Fatal("a receiving hold must never be committed past when holds are not wired")
	}
}

func TestInboundReceiptConsumer_PinnedHoldSchemaIsTheDecodedShape(t *testing.T) {
	raw, err := json.Marshal(pinnedHoldExample(t))
	if err != nil {
		t.Fatal(err)
	}
	var d receiptLineHeldData
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	if d.ReceiptID == "" || d.LineNo != 1 || d.Quantity != 5 || d.Reason != "QC_PENDING" {
		t.Fatalf("decoded = %+v", d)
	}
}
