package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

type fakeCounter struct {
	got []usecases.CountTaskCompletion
	err error
}

func (f *fakeCounter) Execute(_ context.Context, in usecases.CountTaskCompletion) (usecases.CountTaskOutcome, error) {
	f.got = append(f.got, in)
	return usecases.CountBooked, f.err
}

func countData() map[string]any {
	return map[string]any{"task_id": "t1", "task_type": "COUNT", "count_ref": "ct-1", "counted_quantity": 0, "from_bin": "B1"}
}

func TestTaskCompletedConsumer_CountIsHandedToTheCountUseCaseWhenBookingIsOn(t *testing.T) {
	confirm, counter := &fakeConfirmer{}, &fakeCounter{}
	f := newTaskCompletedFixture(confirm)
	f.consumer.Count = counter
	if err := f.consumer.Handle(t.Context(), fcMsg(0, taskCompletedCE(t, "ce-c1", countData()))); err != nil {
		t.Fatal(err)
	}
	if len(confirm.got) != 0 || len(counter.got) != 1 {
		t.Fatalf("confirm=%d count=%d", len(confirm.got), len(counter.got))
	}
	got := counter.got[0]
	if got.EventID != "ce-c1" || got.CountRef != "ct-1" || got.FromBin != "B1" || got.Counted == nil || *got.Counted != 0 {
		t.Fatalf("completion = %+v", got)
	}
}

func TestTaskCompletedConsumer_CountKeepsTheOldPathWhileBookingIsOff(t *testing.T) {
	confirm := &fakeConfirmer{}
	f := newTaskCompletedFixture(confirm)
	if err := f.consumer.Handle(t.Context(), fcMsg(0, taskCompletedCE(t, "ce-c1", countData()))); err != nil {
		t.Fatal(err)
	}
	if len(confirm.got) != 1 || confirm.got[0].TaskType != usecases.CountTaskType {
		t.Fatalf("confirm = %+v", confirm.got)
	}
}

func TestTaskCompletedConsumer_AMalformedCountIsPoison(t *testing.T) {
	f := newTaskCompletedFixture(&fakeConfirmer{})
	f.consumer.Count = &fakeCounter{err: usecases.ErrMalformedCountTask}
	err := f.consumer.Handle(t.Context(), fcMsg(0, taskCompletedCE(t, "ce-c1", countData())))
	if !errors.Is(err, errPoison) {
		t.Fatalf("err = %v, want poison", err)
	}
}
