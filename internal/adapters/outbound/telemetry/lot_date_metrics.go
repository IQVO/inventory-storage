package telemetry

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/claudioed/inventory-storage/internal/application/ports"
)

// containerLotDateUnusableName counts the containers whose lot or expiry text a
// stock unit could not carry (ADR 0065). The operation goes on without it.
const containerLotDateUnusableName = "inventory.container_lot_date_unusable"

// LotDateMetrics implements ports.LotDateMetrics against the global
// MeterProvider (a no-op until Setup installs a real one).
type LotDateMetrics struct {
	counter metric.Int64Counter
}

var _ ports.LotDateMetrics = (*LotDateMetrics)(nil)

// NewLotDateMetrics registers the counter. It only fails if the instrument name
// is invalid, a programming error.
func NewLotDateMetrics() (*LotDateMetrics, error) {
	counter, err := otel.Meter(meterName).Int64Counter(
		containerLotDateUnusableName,
		metric.WithDescription("Containers whose lot or expiry text stock could not take, by part."),
		metric.WithUnit("{container}"),
	)
	if err != nil {
		return nil, err
	}
	return &LotDateMetrics{counter: counter}, nil
}

// ContainerLotDateUnusable adds one container to the series of part.
func (m *LotDateMetrics) ContainerLotDateUnusable(ctx context.Context, part ports.LotDatePart) {
	m.counter.Add(ctx, 1, metric.WithAttributes(attribute.String("part", string(part))))
}
