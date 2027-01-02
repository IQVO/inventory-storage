package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

type failingShortPicker struct {
	err   error
	calls int
}

func (f *failingShortPicker) Execute(_ context.Context, _ usecases.PickShort) (usecases.PickShortResult, error) {
	f.calls++
	return usecases.PickShortResult{}, f.err
}

func shortCE(t *testing.T, data map[string]any) []byte {
	t.Helper()
	return fulfillmentCE(t, "ce-s1", typePickShortReported, data)
}

func TestTaskCompletedConsumer_ShortPickIsSkippedWithoutAHandler(t *testing.T) {
	confirm := &fakeConfirmer{}
	f := newTaskCompletedFixture(confirm)
	if err := f.consumer.Handle(t.Context(), fcMsg(0, shortCE(t, map[string]any{"bin": "B1", "sku": "S1"}))); err != nil {
		t.Fatal(err)
	}
	if len(confirm.got) != 0 {
		t.Fatalf("a short pick confirmed something: %+v", confirm.got)
	}
}

func TestTaskCompletedConsumer_ShortPickErrorClassification(t *testing.T) {
	transient := errors.New("database is down")
	for name, tc := range map[string]struct {
		err    error
		data   map[string]any
		poison bool
	}{
		"malformed report":    {err: usecases.ErrMalformedPickShort, data: map[string]any{"picked_quantity": 1}, poison: true},
		"no picked quantity":  {data: map[string]any{"bin": "B1", "sku": "S1"}, poison: true},
		"undecodable payload": {data: map[string]any{"bin": 7}, poison: true},
		"transient failure":   {err: transient, data: map[string]any{"bin": "B1", "sku": "S1", "picked_quantity": 1}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newTaskCompletedFixture(&fakeConfirmer{})
			f.consumer.ShortPick = &failingShortPicker{err: tc.err}
			err := f.consumer.Handle(t.Context(), fcMsg(0, shortCE(t, tc.data)))
			if err == nil || errors.Is(err, errPoison) != tc.poison {
				t.Fatalf("err = %v, want poison %v", err, tc.poison)
			}
		})
	}
}
