package http_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	inboundhttp "github.com/claudioed/inventory-storage/internal/adapters/inbound/http"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/events"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

func countRouter(t *testing.T) http.Handler {
	t.Helper()
	bins := memory.NewLocationRepo()
	for _, id := range []shared.BinId{"WH1-S-A-A01-01-01-A", "WH1-S-A-A01-01-01-B", "nosite"} {
		if err := bins.Save(t.Context(), location.RehydrateBin(id, 10, 0, 1)); err != nil {
			t.Fatal(err)
		}
	}
	return inboundhttp.NewRouter(&inboundhttp.Server{CountTasks: &usecases.CountTasks{
		Tasks: memory.NewCountTaskRepo(bins), Policies: memory.NewCountPolicyRepo(), Locations: bins,
		Stock: memory.NewStockRepo(), Events: events.NewBufferedPublisher(),
		Clock: memory.NewFixedClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)), ExactShortfall: true,
	}}, nil, "")
}

func TestCountRoutes(t *testing.T) {
	router := countRouter(t)
	const bin = "WH1-S-A-A01-01-01-A"
	for _, tc := range []struct {
		method, path, body string
		status             int
		contains           string
	}{
		{"GET", "/count-policies/WH1", "", 404, "count-policy-not-found"},
		{"PUT", "/count-policies/WH1", `{`, 400, "malformed-request-body"},
		{"PUT", "/count-policies/WH1", `null`, 400, "malformed-request-body"},
		{"PUT", "/count-policies/WH1", `{"dueWithinMinutes":0}`, 422, "invalid-count-policy"},
		{"PUT", "/count-policies/WH1", `{"lowAfterPickThreshold":0,"dueWithinMinutes":60,"blind":false}`, 200, `"blind":false`},
		{"GET", "/count-policies/WH1", "", 200, `"lowAfterPickThreshold":0`},
		{"POST", "/count-tasks", `{`, 400, "malformed-request-body"},
		{"POST", "/count-tasks", `{"binId":""}`, 400, "empty-bin-id"},
		{"POST", "/count-tasks", `{"binId":"nosite"}`, 409, "bin-site-unknown"},
		{"POST", "/count-tasks", `{"binId":"` + bin + `","sku":"SKU-1"}`, 201, `"dueAt":"2026-01-01T01:00:00Z","blind":false`},
		{"POST", "/count-tasks", `{"binId":"WH1-S-A-A01-01-01-B","dueAt":"2026-02-01T00:00:00Z","blind":true}`, 201, `"dueAt":"2026-02-01T00:00:00Z","blind":true`},
		{"GET", "/count-tasks?siteId=WH1&state=OPEN&limit=1", "", 200, `"nextCursor"`},
		{"GET", "/count-tasks?state=DONE", "", 400, "invalid-count-task-state"},
		{"GET", "/count-tasks?nope=1", "", 400, "unknown-query-parameter"},
		{"GET", "/count-tasks?cursor=%21", "", 400, "invalid-cursor"},
		{"GET", "/count-tasks?limit=0", "", 400, "invalid-limit"},
		{"GET", "/count-tasks/nope", "", 404, "count-task-not-found"},
		{"GET", "/count-tasks/ct-1", "", 200, `"reason":"MANUAL"`},
		{"POST", "/count-observations", `{`, 400, "malformed-request-body"},
		{"POST", "/count-observations", `{"observations":[]}`, 422, "invalid-count-observation"},
		{"POST", "/count-observations", `{"observations":[{"binId":"` + bin + `"}]}`, 422, "invalid-count-observation"},
		{"POST", "/count-observations", `{"observations":[{"binId":"` + bin + `","observedQuantity":-1}]}`, 422, "negative-quantity"},
		{"POST", "/count-observations", `{"observations":[{"binId":"","observedQuantity":1}]}`, 400, "empty-bin-id"},
		{"POST", "/count-observations", `{"observations":[{"binId":"x","observedQuantity":1}]}`, 404, "bin-not-found"},
		{"POST", "/count-observations", `{"observations":[{"binId":"` + bin + `","observedQuantity":3}]}`, 200, `"countTaskId":"ct-1"`},
		{"POST", "/count-observations", `{"observations":[{"binId":"` + bin + `","observedQuantity":0}]}`, 200, `"exceptions":[]`},
	} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if rec.Code != tc.status || !strings.Contains(rec.Body.String(), tc.contains) {
			t.Errorf("%s %s %s = %d %s, want %d containing %s", tc.method, tc.path, tc.body, rec.Code, rec.Body.String(), tc.status, tc.contains)
		}
	}
}
