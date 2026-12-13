package memory_test

import (
	"context"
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
