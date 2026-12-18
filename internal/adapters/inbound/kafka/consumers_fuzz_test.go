package kafka

import (
	"context"
	"encoding/json"
	"testing"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// Never-failing use-case fakes: with them, EVERY outcome of Handle is a deterministic
// one (not a CloudEvent, unknown type, malformed payload, rejected command), and the
// consumer contract is that those are logged and returned as nil. A non-nil error
// would make the consumer retry a poison message forever; a panic would kill the process.
type (
	okAllocator  struct{}
	okReleaser   struct{}
	okBooker     struct{}
	okCarton     struct{}
	okHolder     struct{}
	okSlotPlan   struct{}
	okClassifier struct{}
	okPackLevels struct{}
	okReturns    struct{}
)

func (okAllocator) Execute(context.Context, usecases.TransferCommand) (*usecases.Result, error) {
	return &usecases.Result{}, nil
}

func (okReleaser) Execute(context.Context, usecases.TransferReleaseCommand) (*usecases.ReleaseResult, error) {
	return &usecases.ReleaseResult{}, nil
}

func (okBooker) Execute(context.Context, usecases.InboundReceiptLine) (usecases.BookOutcome, error) {
	return "", nil
}

func (okCarton) Execute(context.Context, usecases.ReceiptCarton) (usecases.CartonOutcome, usecases.SettleResult, error) {
	return "", usecases.SettleResult{}, nil
}

func (okHolder) Execute(context.Context, usecases.InboundReceiptHold) (usecases.BookOutcome, error) {
	return "", nil
}

func (okSlotPlan) Execute(context.Context, usecases.SlotPlanApprovedUpdate) (usecases.SlotPlanOutcome, error) {
	return "", nil
}

func (okClassifier) Execute(context.Context, usecases.ProductClassificationUpdate) (usecases.ApplyOutcome, error) {
	return "", nil
}

func (okPackLevels) Declared(context.Context, usecases.PackLevelDeclared) (usecases.PackLevelOutcome, error) {
	return "", nil
}

func (okPackLevels) Retired(context.Context, usecases.PackLevelRetired) (usecases.PackLevelOutcome, error) {
	return "", nil
}

func (okReturns) Execute(context.Context, usecases.ReturnLine) (usecases.ReturnBookOutcome, error) {
	return "", nil
}

// fuzzedEventTypes are the CloudEvents types the consumers dispatch on, plus one
// they must ignore. The fuzzer picks one by index so a mutated payload reaches every
// decode path, not just the "unknown type" early return.
var fuzzedEventTypes = []string{
	typeTransferAllocationRequested,
	typeTransferAllocationReleaseRequested,
	typeReceiptLineReceived,
	typeReceiptCartonReceived,
	typeReceiptLineHeld,
	typeSlotPlanApproved,
	typeProductMasterClassified,
	typeProductPackLevelDeclared,
	typeProductPackLevelRetired,
	typeReturnLineStaged,
	"com.warehouse.wms.somebody.else.Unrelated",
}

type fuzzedConsumer struct {
	name   string
	handle func(context.Context, kafkago.Message) error
}

func fuzzedConsumers() []fuzzedConsumer {
	lg := quietLogger()
	return []fuzzedConsumer{
		{"transfer", (&Consumer{Allocate: okAllocator{}, Release: okReleaser{}, Logger: lg}).Handle},
		{"inbound-receipt", (&InboundReceiptConsumer{Book: okBooker{}, Carton: okCarton{}, Hold: okHolder{}, Logger: lg}).Handle},
		{"slot-plan", (&SlotPlanConsumer{Apply: okSlotPlan{}, Logger: lg}).Handle},
		{"product-master", (&ProductMasterConsumer{Apply: okClassifier{}, Packaging: okPackLevels{}, Logger: lg}).Handle},
		{"return-line", (&ReturnLineConsumer{Book: okReturns{}, Logger: lg}).Handle},
	}
}

func cloudEvent(id, typ string, data []byte) []byte {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": typ,
		"time": "2026-10-08T14:00:00Z", "datacontenttype": "application/json",
	}
	if json.Valid(data) {
		env["data"] = json.RawMessage(data)
	} else {
		env["data"] = string(data)
	}
	b, err := json.Marshal(env)
	if err != nil {
		return nil
	}
	return b
}

// FuzzConsumersHandleEventData: a well-formed CloudEvent envelope around ANY data
// payload never panics a consumer and never makes it return an error.
func FuzzConsumersHandleEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", []byte(`{"transfer_id":"t1","sku":"SKU-1","quantity":3}`))
	f.Add(uint8(2), "ev-2", []byte(`{"receipt_id":"r","asn_number":"A","line_no":1,"sku":"S","quantity":-1,"condition":"Good"}`))
	f.Add(uint8(3), "ev-3", []byte(`{"contents":[{"line_no":2,"qty":"x"}],"sealed":"yes"}`))
	f.Add(uint8(6), "ev-4", []byte(`null`))
	f.Add(uint8(7), "ev-5", []byte(`[]`))
	f.Add(uint8(9), "", []byte(`{"lines":{}}`))
	consumers := fuzzedConsumers()
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		typ := fuzzedEventTypes[int(typeIdx)%len(fuzzedEventTypes)]
		raw := cloudEvent(id, typ, data)
		if raw == nil {
			t.Skip()
		}
		for _, c := range consumers {
			if err := c.handle(context.Background(), kafkago.Message{Value: raw}); err != nil {
				t.Fatalf("%s consumer returned %v for a never-failing use case (type %s, data %q)", c.name, err, typ, data)
			}
		}
	})
}

// FuzzConsumersHandleRawMessage: any bytes at all on the topic never panic a consumer
// and never make it return an error (a non-CloudEvent is logged and skipped).
func FuzzConsumersHandleRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte(`{"specversion":"1.0","id":"1","source":"/s","type":"` + typeSlotPlanApproved + `"}`))
	f.Add([]byte{0x00, 0xff, '{'})
	consumers := fuzzedConsumers()
	f.Fuzz(func(t *testing.T, raw []byte) {
		for _, c := range consumers {
			if err := c.handle(context.Background(), kafkago.Message{Value: raw}); err != nil {
				t.Fatalf("%s consumer returned %v for raw %q", c.name, err, raw)
			}
		}
	})
}
