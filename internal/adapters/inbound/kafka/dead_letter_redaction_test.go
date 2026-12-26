package kafka

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// A use-case failure that quotes a value never reaches x-dlq-error with it.
func TestDeadLetterHeaderNeverQuotesPostgresValues(t *testing.T) {
	msg := fcMsg(1, taskCompletedCE(t, "evt-1", pickData("order-1")))
	f := newTaskCompletedFixture(&fakeConfirmer{always: &pgconn.PgError{Code: "22P02", Message: `invalid input: "s3cret"`}}, msg)
	if err := f.consumer.settle(context.Background(), msg); err != nil {
		t.Fatalf("settle: %v", err)
	}
	dead := f.dlq.messages()
	if len(dead) != 1 {
		t.Fatalf("dead letters = %d", len(dead))
	}
	for _, h := range dead[0].Headers {
		if strings.Contains(string(h.Value), "s3cret") {
			t.Errorf("header %s quotes the value: %s", h.Key, h.Value)
		}
	}
}
