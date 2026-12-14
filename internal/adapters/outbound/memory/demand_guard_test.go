package memory_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
)

func TestDemandGuard_SerialisesOneDemandOnly(t *testing.T) {
	g := memory.NewDemandGuard()
	ctx := context.Background()
	release, err := g.Lock(ctx, "D-1")
	if err != nil {
		t.Fatal(err)
	}
	other, err := g.Lock(ctx, "D-2")
	if err != nil {
		t.Fatal("another demand must not wait:", err)
	}
	other()

	acquired := make(chan func())
	go func() {
		r, _ := g.Lock(ctx, "D-1")
		acquired <- r
	}()
	select {
	case <-acquired:
		t.Fatal("a second holder of D-1 got the lock while the first held it")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	release() // a second release is a no-op
	select {
	case r := <-acquired:
		r()
	case <-time.After(time.Second):
		t.Fatal("the waiter never got D-1 after the release")
	}
	again, err := g.Lock(ctx, "D-1")
	if err != nil {
		t.Fatal(err)
	}
	again()
}

// A waiter whose ctx ends gives up with ctx.Err() and holds nothing: the
// holder's release still frees the demand for the next request, and once
// nobody holds or waits for the demand its entry is gone.
func TestDemandGuard_AWaiterGivesUpWhenItsContextEnds(t *testing.T) {
	g := memory.NewDemandGuard()
	release, err := g.Lock(context.Background(), "D-1")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := g.Lock(ctx, "D-1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	release()
	if n := g.Keys(); n != 0 {
		t.Fatalf("%d demand entries left after the holder released and the waiter gave up, want 0", n)
	}
	bounded, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	next, err := g.Lock(bounded, "D-1")
	if err != nil {
		t.Fatalf("the demand stayed locked: %v", err)
	}
	next()
	if n := g.Keys(); n != 0 {
		t.Fatalf("%d demand entries left, want 0", n)
	}
}
