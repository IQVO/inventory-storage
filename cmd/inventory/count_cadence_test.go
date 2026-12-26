package main

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/events"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

func TestCountProgramme_IsWiredIntoThePickLevelEmitter(t *testing.T) {
	if (adapterSet{}).countProgramme(nil) != nil {
		t.Fatal("no count repositories, no count programme")
	}
	bins := memory.NewLocationRepo()
	a := adapterSet{countTasks: memory.NewCountTaskRepo(bins), countPolicies: memory.NewCountPolicyRepo(), exactShortfall: true, binLevels: memory.NewBinLevelLedger(memory.NewStockRepo())}
	got := a.levelEmitter(memory.NewFixedClock(time.Unix(0, 0))).Counts
	if got == nil || !got.ExactShortfall {
		t.Fatalf("emitter count programme = %+v", got)
	}
}

func TestStartCountCadence(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	startCountCadence(nil, time.Second, logger)()
	startCountCadence(&usecases.CountTasks{}, 0, logger)()

	bins := memory.NewLocationRepo()
	if err := bins.Save(t.Context(), location.RehydrateBin("WH1-S-A-A01-01-01-A", 10, shared.Quantity(1), 1)); err != nil {
		t.Fatal(err)
	}
	policies := memory.NewCountPolicyRepo()
	p := count.DefaultPolicy("WH1")
	p.CadenceIntervalHours = 1
	if err := policies.Save(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	uc := &usecases.CountTasks{
		Tasks: memory.NewCountTaskRepo(bins), Policies: policies, Locations: bins, Events: events.NewBufferedPublisher(),
		Clock: memory.NewFixedClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)), ExactShortfall: true,
	}
	stop := startCountCadence(uc, time.Millisecond, logger)
	defer stop()
	deadline := time.Now().Add(5 * time.Second)
	for {
		tasks, err := uc.List(t.Context(), count.Query{})
		if err != nil {
			t.Fatal(err)
		}
		if len(tasks) == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the sweep raised no task")
		}
		time.Sleep(time.Millisecond)
	}
}
