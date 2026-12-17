package http_test

import (
	"bytes"
	"encoding/json"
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
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// POST /bins/{binId}/cycle-counts (with lines), GET /count-overages,
// GET /count-overages/{id} and POST /count-overages/{id}/decisions (ADR 0057)
// over in-memory repos. The Idempotency-Key behaviour needs Postgres and is
// covered by the route table in idempotency_routes_integration_test.go.

const overageBin = "WH1-STOR-AMB-A01-01-01-A"

type overageServer struct {
	handler  http.Handler
	stock    *memory.StockRepo
	overages *memory.CountOverageRepo
	events   *events.BufferedPublisher
	clock    *memory.FixedClock
}

func newOverageServer(t *testing.T) overageServer {
	t.Helper()
	stockRepo, locations, overages := memory.NewStockRepo(), memory.NewLocationRepo(), memory.NewCountOverageRepo()
	publisher := events.NewBufferedPublisher()
	clock := memory.NewFixedClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	bin, err := location.NewBin(overageBin, 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := locations.Save(t.Context(), bin); err != nil {
		t.Fatal(err)
	}
	s := &inboundhttp.Server{
		RunCycleCount:     &usecases.RunCycleCount{Stock: stockRepo, Events: publisher, Clock: clock, Overages: overages},
		ListCountOverages: &usecases.ListCountOverages{Overages: overages},
		ReconcileCountOverage: &usecases.ReconcileCountOverage{
			Overages: overages, Stock: stockRepo, Locations: locations, Events: publisher, Clock: clock,
		},
	}
	return overageServer{handler: inboundhttp.NewRouter(s, nil, ""), stock: stockRepo, overages: overages, events: publisher, clock: clock}
}

func (os overageServer) do(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	os.handler.ServeHTTP(rec, req)
	return rec
}

// count runs a cycle count on the bin and decodes the answer.
func (os overageServer) count(t *testing.T, body string) (int, countJSON, *httptest.ResponseRecorder) {
	t.Helper()
	rec := os.do(http.MethodPost, "/bins/"+overageBin+"/cycle-counts", body)
	var out countJSON
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out, rec
}

type overageJSON struct {
	ID          string `json:"id"`
	CountID     string `json:"countId"`
	BinID       string `json:"binId"`
	SKU         string `json:"sku"`
	OwnerRef    string `json:"ownerRef"`
	Quantity    int    `json:"quantity"`
	State       string `json:"state"`
	DetectedAt  string `json:"detectedAt"`
	DecidedAt   string `json:"decidedAt"`
	Note        string `json:"note"`
	StockUnitID string `json:"stockUnitId"`
}

type countJSON struct {
	Discrepancy bool          `json:"discrepancy"`
	CountID     string        `json:"countId"`
	Overages    []overageJSON `json:"overages"`
}

func overageProblemSlug(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var p struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("not a problem body: %s", rec.Body.String())
	}
	return p.Type[strings.LastIndex(p.Type, "/")+1:]
}

func (os overageServer) seedStock(t *testing.T, sku string, qty int) {
	t.Helper()
	id, _ := os.stock.NextID(t.Context())
	u, err := stock.NewLooseUnit(id, shared.SKU(sku), overageBin, shared.Quantity(qty), "WH1", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.stock.Save(t.Context(), u); err != nil {
		t.Fatal(err)
	}
}

func TestCycleCountEndpoint_OverageAnswersTheRecordedOverages(t *testing.T) {
	os := newOverageServer(t)
	os.seedStock(t, "SKU-1", 10)

	code, out, rec := os.count(t, `{"countedQuantity":15,"lines":[{"sku":"SKU-1","counted":10},{"sku":"SKU-9","ownerRef":"seller-a","counted":5}]}`)
	if code != http.StatusOK || !out.Discrepancy || out.CountID == "" || len(out.Overages) != 1 {
		t.Fatalf("count = %d %s", code, rec.Body.String())
	}
	o := out.Overages[0]
	if o.SKU != "SKU-9" || o.OwnerRef != "seller-a" || o.Quantity != 5 || o.State != "OPEN" || o.CountID != out.CountID ||
		o.BinID != overageBin || o.DetectedAt != "2026-12-12T12:00:00Z" || o.DecidedAt != "" || o.StockUnitID != "" {
		t.Fatalf("overage = %+v", o)
	}
}

func TestCycleCountEndpoint_NoOverageKeepsTheOldShape(t *testing.T) {
	os := newOverageServer(t)
	os.seedStock(t, "SKU-1", 10)
	_, _, rec := os.count(t, `{"countedQuantity":10}`)
	if strings.Contains(rec.Body.String(), "overages") || strings.Contains(rec.Body.String(), "countId") {
		t.Fatalf("a clean count carries overage fields: %s", rec.Body.String())
	}
}

func TestCycleCountEndpoint_LineProblems(t *testing.T) {
	os := newOverageServer(t)
	os.seedStock(t, "SKU-1", 10)
	cases := map[string]struct {
		body   string
		status int
		slug   string
	}{
		"lines do not add up":  {`{"countedQuantity":15,"lines":[{"sku":"SKU-1","counted":10}]}`, 422, "count-lines-mismatch"},
		"duplicate line":       {`{"countedQuantity":12,"lines":[{"sku":"SKU-1","counted":6},{"sku":"SKU-1","counted":6}]}`, 422, "duplicate-count-line"},
		"line without counted": {`{"countedQuantity":10,"lines":[{"sku":"SKU-1"}]}`, 400, "count-line-counted-required"},
		"line without sku":     {`{"countedQuantity":10,"lines":[{"counted":10}]}`, 400, "empty-sku"},
		"bad owner":            {`{"countedQuantity":10,"lines":[{"sku":"SKU-1","ownerRef":"bad owner!","counted":10}]}`, 400, "invalid-owner-ref"},
		"null lines":           {`{"countedQuantity":10,"lines":null}`, 400, "malformed-request-body"},
		"surplus beyond int32": {`{"countedQuantity":3000000000}`, 422, "count-quantity-too-large"},
		"negative line":        {`{"countedQuantity":10,"lines":[{"sku":"SKU-1","counted":-1}]}`, 422, "negative-quantity"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			code, _, rec := os.count(t, tc.body)
			if code != tc.status || overageProblemSlug(t, rec) != tc.slug {
				t.Fatalf("got %d %s, want %d %s", code, rec.Body.String(), tc.status, tc.slug)
			}
		})
	}
	if len(os.events.Events()) != 0 {
		t.Fatalf("a refused count published %d events", len(os.events.Events()))
	}
}

func TestCountOverages_ListGetAndPage(t *testing.T) {
	os := newOverageServer(t)
	os.seedStock(t, "SKU-1", 10)
	var ids []string
	for _, counted := range []int{12, 14, 17} {
		_, out, _ := os.count(t, `{"countedQuantity":`+itoa(counted)+`}`)
		ids = append(ids, out.Overages[0].ID)
		os.clock.Advance(time.Minute)
	}
	if rec := os.do(http.MethodPost, "/count-overages/"+ids[0]+"/decisions", `{"decision":"REJECT","note":"miscount"}`); rec.Code != http.StatusOK {
		t.Fatalf("reject = %d %s", rec.Code, rec.Body.String())
	}

	list := func(path string) (items []overageJSON, next string) {
		t.Helper()
		rec := os.do(http.MethodGet, path, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("%s = %d: %s", path, rec.Code, rec.Body.String())
		}
		var body struct {
			Items      []overageJSON `json:"items"`
			NextCursor string        `json:"nextCursor"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body.Items, body.NextCursor
	}
	requireFilters(t, list, ids)
	requirePages(t, list, ids)

	rec := os.do(http.MethodGet, "/count-overages/"+ids[1], "")
	var one overageJSON
	_ = json.Unmarshal(rec.Body.Bytes(), &one)
	if rec.Code != http.StatusOK || one.ID != ids[1] || one.Quantity != 4 || one.State != "OPEN" {
		t.Fatalf("get = %d %s", rec.Code, rec.Body.String())
	}
	if rec := os.do(http.MethodGet, "/count-overages/co-nope", ""); rec.Code != http.StatusNotFound || overageProblemSlug(t, rec) != "count-overage-not-found" {
		t.Fatalf("unknown id = %d %s", rec.Code, rec.Body.String())
	}
}

func requireFilters(t *testing.T, list func(string) ([]overageJSON, string), ids []string) {
	t.Helper()
	if all, _ := list("/count-overages"); len(all) != 3 || all[0].ID != ids[0] || all[2].ID != ids[2] {
		t.Fatalf("all = %+v, want three oldest first", all)
	}
	if open, _ := list("/count-overages?state=OPEN"); len(open) != 2 || open[0].ID != ids[1] {
		t.Fatalf("open = %+v", open)
	}
	if rejected, _ := list("/count-overages?state=REJECTED&binId=" + overageBin); len(rejected) != 1 || rejected[0].Note != "miscount" || rejected[0].DecidedAt == "" {
		t.Fatalf("rejected = %+v", rejected)
	}
	if none, _ := list("/count-overages?binId=OTHER-BIN"); len(none) != 0 {
		t.Fatalf("other bin = %+v", none)
	}
}

func requirePages(t *testing.T, list func(string) ([]overageJSON, string), ids []string) {
	t.Helper()
	first, next := list("/count-overages?limit=2")
	if len(first) != 2 || next == "" {
		t.Fatalf("first page = %d, cursor %q", len(first), next)
	}
	if second, end := list("/count-overages?limit=2&cursor=" + next); len(second) != 1 || second[0].ID != ids[2] || end != "" {
		t.Fatalf("second page = %+v cursor %q", second, end)
	}
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func TestListCountOverages_RejectsBadQueries(t *testing.T) {
	os := newOverageServer(t)
	for path, slug := range map[string]string{
		"/count-overages?state=CLOSED":   "invalid-overage-state",
		"/count-overages?state=":         "invalid-overage-state",
		"/count-overages?limit=0":        "invalid-limit",
		"/count-overages?cursor=garbage": "invalid-cursor",
		"/count-overages?after=x":        "unknown-query-parameter",
		"/count-overages?sku=SKU-1":      "unknown-query-parameter",
	} {
		rec := os.do(http.MethodGet, path, "")
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s = %d, want 400: %s", path, rec.Code, rec.Body.String())
			continue
		}
		if slug != "" && overageProblemSlug(t, rec) != slug {
			t.Errorf("%s problem = %s, want %s", path, overageProblemSlug(t, rec), slug)
		}
	}
}

func TestPostCountOverageDecision_ApproveBooksTheStock(t *testing.T) {
	os := newOverageServer(t)
	os.seedStock(t, "SKU-1", 10)
	_, out, _ := os.count(t, `{"countedQuantity":13}`)
	id := out.Overages[0].ID

	rec := os.do(http.MethodPost, "/count-overages/"+id+"/decisions", `{"decision":"APPROVE","sku":"SKU-7","note":"found"}`)
	var got overageJSON
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if rec.Code != http.StatusOK || got.State != "APPROVED" || got.SKU != "SKU-7" || got.Quantity != 3 || got.StockUnitID == "" ||
		got.Note != "found" || got.DecidedAt != "2026-12-12T12:00:00Z" {
		t.Fatalf("approve = %d %s", rec.Code, rec.Body.String())
	}
	unit, _ := os.stock.FindByID(t.Context(), got.StockUnitID)
	if unit == nil || unit.SKU() != "SKU-7" || unit.Quantity().Int() != 3 || unit.BinID() != overageBin {
		t.Fatalf("booked unit = %+v", unit)
	}
	// A second decision, either way, is the closed overage.
	for _, d := range []string{"APPROVE", "REJECT"} {
		rec := os.do(http.MethodPost, "/count-overages/"+id+"/decisions", `{"decision":"`+d+`","sku":"SKU-7"}`)
		if rec.Code != http.StatusConflict || overageProblemSlug(t, rec) != "count-overage-closed" {
			t.Fatalf("second %s = %d %s", d, rec.Code, rec.Body.String())
		}
	}
}

func TestPostCountOverageDecision_Problems(t *testing.T) {
	os := newOverageServer(t)
	os.seedStock(t, "SKU-1", 10)
	_, out, _ := os.count(t, `{"countedQuantity":13}`)
	id := out.Overages[0].ID
	cases := map[string]struct {
		path, body string
		status     int
		slug       string
	}{
		"unknown overage":      {"/count-overages/co-nope/decisions", `{"decision":"REJECT"}`, 404, "count-overage-not-found"},
		"no decision":          {"/count-overages/" + id + "/decisions", `{}`, 422, "invalid-overage-decision"},
		"unknown decision":     {"/count-overages/" + id + "/decisions", `{"decision":"MAYBE"}`, 422, "invalid-overage-decision"},
		"approval without sku": {"/count-overages/" + id + "/decisions", `{"decision":"APPROVE"}`, 422, "overage-sku-required"},
		"note too long":        {"/count-overages/" + id + "/decisions", `{"decision":"REJECT","note":"` + strings.Repeat("n", 501) + `"}`, 422, "overage-note-too-long"},
		"malformed body":       {"/count-overages/" + id + "/decisions", `{`, 400, "malformed-request-body"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			rec := os.do(http.MethodPost, tc.path, tc.body)
			if rec.Code != tc.status || overageProblemSlug(t, rec) != tc.slug {
				t.Fatalf("got %d %s, want %d %s", rec.Code, rec.Body.String(), tc.status, tc.slug)
			}
		})
	}
	if os.do(http.MethodGet, "/count-overages/"+id, "").Code != http.StatusOK {
		t.Fatal("the overage must stay readable")
	}
	var open overageJSON
	_ = json.Unmarshal(os.do(http.MethodGet, "/count-overages/"+id, "").Body.Bytes(), &open)
	if open.State != "OPEN" {
		t.Fatalf("a refused decision changed the overage: %+v", open)
	}
}

func TestPostCountOverageDecision_BinFullIsAConflictAndStaysOpen(t *testing.T) {
	os := newOverageServer(t)
	os.seedStock(t, "SKU-1", 10)
	_, out, _ := os.count(t, `{"countedQuantity":30}`) // surplus of 20 into a bin of capacity 20 that already holds 0 occupancy recorded
	id := out.Overages[0].ID
	rec := os.do(http.MethodPost, "/count-overages/"+id+"/decisions", `{"decision":"APPROVE","sku":"SKU-7"}`)
	// The seeded stock never went through Occupy, so 20 fits exactly; a second
	// approval of the same size must not.
	if rec.Code != http.StatusOK {
		t.Fatalf("first approval = %d %s", rec.Code, rec.Body.String())
	}
	_, out, _ = os.count(t, `{"countedQuantity":50}`)
	rec = os.do(http.MethodPost, "/count-overages/"+out.Overages[0].ID+"/decisions", `{"decision":"APPROVE","sku":"SKU-8"}`)
	if rec.Code != http.StatusConflict || overageProblemSlug(t, rec) != "bin-full" {
		t.Fatalf("second approval = %d %s, want 409 bin-full", rec.Code, rec.Body.String())
	}
}
