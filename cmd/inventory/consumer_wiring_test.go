package main

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// The two Kafka receipt consumers must stage into the adapter set's ledger,
// and the ReceiptLineHeld handler must hold only what is staged: a builder
// that drops the ledger silently brings back the double count (reviewer
// mutants M1, M2, M3).
func TestNewInboundReceiptConsumer_WiresTheStagedLedgerIntoTheReceiptAndTheHold(t *testing.T) {
	set := stagedAdapters()
	cfg := config{kafkaBrokers: []string{"127.0.0.1:1"}, inboundReceiptConsumerGroup: "wiring-test"}
	consumer := newInboundReceiptConsumer(quietLogger(), cfg, set, nil)
	t.Cleanup(func() { _ = consumer.Close() })

	book, ok := consumer.Book.(*usecases.BookInboundReceiptLine)
	if !ok {
		t.Fatalf("Book is %T", consumer.Book)
	}
	if receive, ok := book.Receive.(*usecases.ReceiveStock); !ok || receive.Staged != set.staged {
		t.Fatal("a Good ReceiptLineReceived must stage into the ledger")
	}
	hold, _ := consumer.Hold.(*usecases.HoldInboundReceiptLine)
	if hold == nil || hold.Staged != set.staged || hold.Events != set.publisher || hold.Clock == nil {
		t.Fatalf("ReceiptLineHeld must move staged units and publish the shortfall: %+v", hold)
	}
}

func TestNewReturnLineConsumer_WiresTheStagedLedgerIntoTheReceipt(t *testing.T) {
	set := stagedAdapters()
	cfg := config{kafkaBrokers: []string{"127.0.0.1:1"}, returnLineConsumerGroup: "wiring-test"}
	consumer := newReturnLineConsumer(quietLogger(), cfg, set)
	t.Cleanup(func() { _ = consumer.Close() })

	book, ok := consumer.Book.(*usecases.BookReturnLine)
	if !ok {
		t.Fatalf("Book is %T", consumer.Book)
	}
	if receive, ok := book.Receive.(*usecases.ReceiveStock); !ok || receive.Staged != set.staged {
		t.Fatal("a ReturnLineStaged must stage into the ledger")
	}
}
