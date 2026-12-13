package telemetry

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/claudioed/inventory-storage/internal/application/ports"
)

// stagedStowOverdrawName counts the units a stow placed with no staged stock
// to draw from (ADR 0058): stock received before the staged ledger existed,
// or a stow the receipt never booked. A stow is never refused for it, so this
// counter is the only place the gap shows.
const stagedStowOverdrawName = "inventory.staged_stow_overdraw_units"

// StagedStockMetrics implements ports.StagedStockMetrics against the global
// MeterProvider (a no-op until Setup installs a real one).
type StagedStockMetrics struct {
	counter metric.Int64Counter
}

var _ ports.StagedStockMetrics = (*StagedStockMetrics)(nil)

// NewStagedStockMetrics registers the counter. It only fails if the
// instrument name is invalid, a programming error.
func NewStagedStockMetrics() (*StagedStockMetrics, error) {
	counter, err := otel.Meter(meterName).Int64Counter(
		stagedStowOverdrawName,
		metric.WithDescription("Units stowed with no staged stock to draw from (lenient stow)."),
		metric.WithUnit("{unit}"),
	)
	if err != nil {
		return nil, err
	}
	return &StagedStockMetrics{counter: counter}, nil
}

// StowOverdraw adds units to the counter.
func (m *StagedStockMetrics) StowOverdraw(ctx context.Context, units int) {
	m.counter.Add(ctx, int64(units))
}
