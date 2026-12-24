package http_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	inboundhttp "github.com/claudioed/inventory-storage/internal/adapters/inbound/http"
	"github.com/claudioed/inventory-storage/internal/analytics/report"
)

// collectedMetricNames installs a manual-reader MeterProvider globally for
// the duration of the test and returns a func that reports the names of
// every metric collected from it. It must be called BEFORE the router under
// test is built: otelchimetric binds to otel.GetMeterProvider() at
// construction time.
func collectedMetricNames(t *testing.T) func() map[string]bool {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	return func() map[string]bool {
		t.Helper()
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &rm); err != nil {
			t.Fatalf("collect metrics: %v", err)
		}
		names := map[string]bool{}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				names[m.Name] = true
			}
		}
		return names
	}
}

// ADR-0016 Tier 1: every HTTP server in the fleet emits
// http.server.request.duration via otelchimetric. The reports router
// previously registered otelchi (traces) only.
// lagStore is the smallest report.ReportStore this wiring needs: the
// freshness route only reads the lag.
type lagStore struct{}

func (lagStore) Query(context.Context, report.ReportQuery) (report.FlowAccuracyReport, error) {
	return report.FlowAccuracyReport{}, nil
}

func (lagStore) FreshnessLag(context.Context) (time.Duration, error) {
	return 90 * time.Second, nil
}

func TestReportsRouter_EmitsStandardHTTPServerMetrics(t *testing.T) {
	collect := collectedMetricNames(t)
	router := inboundhttp.NewReportsRouter(&inboundhttp.ReportsHandlers{Store: lagStore{}}, nil, "inventory-storage-reports")

	// A real report route, not the probe: /healthz is excluded from the RED
	// histogram, so the wiring is pinned on a route that is recorded.
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/reports/flow-accuracy/freshness", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /reports/flow-accuracy/freshness = %d, want 200", rec.Code)
	}

	names := collect()
	if !names["http.server.request.duration"] {
		t.Errorf("http.server.request.duration not emitted by the reports router; got %v", names)
	}
}
