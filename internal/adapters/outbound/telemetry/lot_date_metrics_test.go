package telemetry_test

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/telemetry"
	"github.com/claudioed/inventory-storage/internal/application/ports"
)

func TestLotDateMetrics_CountsUnusableContainersByPart(t *testing.T) {
	reader := metric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(metric.NewMeterProvider(metric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	metrics, err := telemetry.NewLotDateMetrics()
	if err != nil {
		t.Fatalf("NewLotDateMetrics: %v", err)
	}
	ctx := context.Background()
	metrics.ContainerLotDateUnusable(ctx, ports.LotDatePartLot)
	metrics.ContainerLotDateUnusable(ctx, ports.LotDatePartExpiry)
	metrics.ContainerLotDateUnusable(ctx, ports.LotDatePartExpiry)

	var collected metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &collected); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(collected.ScopeMetrics) != 1 || len(collected.ScopeMetrics[0].Metrics) != 1 {
		t.Fatalf("collected %+v, want one instrument", collected.ScopeMetrics)
	}
	m := collected.ScopeMetrics[0].Metrics[0]
	sum, ok := m.Data.(metricdata.Sum[int64])
	if m.Name != "inventory.container_lot_date_unusable" || !ok || !sum.IsMonotonic {
		t.Fatalf("instrument %s is %T, want a monotonic int64 Sum", m.Name, m.Data)
	}
	counts := map[string]int64{}
	for _, point := range sum.DataPoints {
		part, _ := point.Attributes.Value("part")
		counts[part.AsString()] = point.Value
	}
	if counts["lot"] != 1 || counts["expiry"] != 2 {
		t.Fatalf("counts = %v, want lot=1 expiry=2", counts)
	}
}
