package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/claudioed/inventory-storage/internal/application/errdesc"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// startCountCadence sweeps the count cadence (ADR 0063) every interval and
// returns the stop func. COUNT_CADENCE_SWEEP_INTERVAL unset or 0 starts
// nothing. Two replicas may sweep at once: one OPEN task per bin keeps that
// harmless.
func startCountCadence(uc *usecases.CountTasks, interval time.Duration, logger *slog.Logger) func() {
	if uc == nil || interval <= 0 {
		logger.Info("count cadence sweep disabled (COUNT_CADENCE_SWEEP_INTERVAL unset or 0)")
		return func() {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				sweepCountCadence(ctx, uc, logger)
			}
		}
	}()
	logger.Info("count cadence sweep started", "interval", interval)
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(shutdownDrainTimeout):
			logger.Warn("count cadence sweep did not stop before the shutdown drain deadline")
		}
	}
}

func sweepCountCadence(ctx context.Context, uc *usecases.CountTasks, logger *slog.Logger) {
	raised, err := uc.SweepCadence(ctx)
	if err != nil {
		logger.Error("count cadence sweep failed", "raised", raised, "error", errdesc.Line(err))
		return
	}
	if raised > 0 {
		logger.Info("count cadence sweep raised tasks", "raised", raised)
	}
}
