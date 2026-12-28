package http

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/claudioed/inventory-storage/internal/adapters/inbound/http/page"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// --- count tasks, policies and observations (ADR 0063) -------------------------

type countPolicyBody struct {
	// SiteID is response-only: the path names the site.
	SiteID                string `json:"siteId,omitempty"`
	LowAfterPickThreshold *int   `json:"lowAfterPickThreshold,omitempty"`
	OverageRecount        bool   `json:"overageRecount"`
	ObservationRecount    bool   `json:"observationRecount"`
	ShortPickRecount      bool   `json:"shortPickRecount"`
	CadenceIntervalHours  int    `json:"cadenceIntervalHours"`
	DueWithinMinutes      *int   `json:"dueWithinMinutes,omitempty"`
	Blind                 *bool  `json:"blind,omitempty"`
}

type countTaskResponse struct {
	ID       string `json:"id"`
	SiteID   string `json:"siteId"`
	BinID    string `json:"binId"`
	SKU      string `json:"sku,omitempty"`
	Reason   string `json:"reason"`
	DueAt    string `json:"dueAt"`
	Blind    bool   `json:"blind"`
	State    string `json:"state"`
	Outcome  string `json:"outcome,omitempty"`
	RaisedAt string `json:"raisedAt"`
	ClosedAt string `json:"closedAt,omitempty"`
}

type raiseCountTaskRequest struct {
	BinID string     `json:"binId"`
	SKU   string     `json:"sku"`
	DueAt *time.Time `json:"dueAt"`
	Blind *bool      `json:"blind"`
}

type countObservationsRequest struct {
	Observations []struct {
		BinID            string `json:"binId"`
		ObservedQuantity *int   `json:"observedQuantity"`
	} `json:"observations"`
}

type countExceptionResponse struct {
	BinID       string `json:"binId"`
	CountTaskID string `json:"countTaskId,omitempty"`
}

type countObservationsResponse struct {
	Exceptions []countExceptionResponse `json:"exceptions"`
}

func toCountPolicyBody(p count.Policy) countPolicyBody {
	due, blind := p.DueWithinMinutes, p.Blind
	return countPolicyBody{
		SiteID: p.SiteID.String(), LowAfterPickThreshold: p.LowAfterPickThreshold, OverageRecount: p.OverageRecount,
		ObservationRecount: p.ObservationRecount, ShortPickRecount: p.ShortPickRecount, CadenceIntervalHours: p.CadenceIntervalHours, DueWithinMinutes: &due, Blind: &blind,
	}
}

func toCountTaskResponse(t *count.Task) countTaskResponse {
	r := t.Record()
	out := countTaskResponse{
		ID: r.ID, SiteID: r.SiteID.String(), BinID: r.BinID.String(), SKU: r.SKU.String(), Reason: string(r.Reason),
		DueAt: r.DueAt.UTC().Format(timeFormat), Blind: r.Blind, State: string(r.State), Outcome: string(r.Outcome),
		RaisedAt: r.RaisedAt.UTC().Format(timeFormat),
	}
	if !r.ClosedAt.IsZero() {
		out.ClosedAt = r.ClosedAt.UTC().Format(timeFormat)
	}
	return out
}

// mountCountRoutes registers the count programme's routes.
func (s *Server) mountCountRoutes(r, post chi.Router) {
	r.Put("/count-policies/{siteId}", s.handlePutCountPolicy)
	r.Get("/count-policies/{siteId}", s.handleGetCountPolicy)
	r.Get("/count-tasks", s.handleListCountTasks)
	r.Get("/count-tasks/{id}", s.handleGetCountTask)
	post.Post("/count-tasks", s.handleRaiseCountTask)
	post.Post("/count-observations", s.handlePostCountObservations)
}

func (s *Server) handlePutCountPolicy(w http.ResponseWriter, r *http.Request) {
	site, err := shared.NewSiteID(chi.URLParam(r, "siteId"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	var req *countPolicyBody
	if !decodeJSON(w, r, &req) {
		return
	}
	// The body is an object: a JSON null would otherwise reset the policy.
	if req == nil {
		writeProblem(w, http.StatusBadRequest, problemMalformedJSON, "the body must be a JSON object", r.URL.Path)
		return
	}
	p := count.DefaultPolicy(site)
	p.LowAfterPickThreshold, p.OverageRecount = req.LowAfterPickThreshold, req.OverageRecount
	p.ObservationRecount, p.CadenceIntervalHours = req.ObservationRecount, req.CadenceIntervalHours
	p.ShortPickRecount = req.ShortPickRecount
	if req.DueWithinMinutes != nil {
		p.DueWithinMinutes = *req.DueWithinMinutes
	}
	if req.Blind != nil {
		p.Blind = *req.Blind
	}
	if err := s.CountTasks.SetPolicy(r.Context(), p); err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toCountPolicyBody(p))
}

func (s *Server) handleGetCountPolicy(w http.ResponseWriter, r *http.Request) {
	site, err := shared.NewSiteID(chi.URLParam(r, "siteId"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	p, err := s.CountTasks.Policy(r.Context(), site)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toCountPolicyBody(p))
}

func countTaskPosition(t *count.Task) page.Position {
	r := t.Record()
	return page.Position{Sort: r.RaisedAt.UTC().Format(time.RFC3339Nano), ID: r.ID}
}

func countTaskAfter(pos *page.Position) (*count.PageAfter, error) {
	if pos == nil {
		return nil, nil
	}
	raisedAt, err := time.Parse(time.RFC3339Nano, pos.Sort)
	if err != nil {
		return nil, page.ErrInvalidCursor
	}
	return &count.PageAfter{RaisedAt: raisedAt, ID: pos.ID}, nil
}

// countTaskQuery reads the siteId, binId and state filters. On a bad value it
// has already written the 400 problem and reports ok == false.
func countTaskQuery(w http.ResponseWriter, r *http.Request) (q count.Query, ok bool) {
	query := r.URL.Query()
	q.SiteID = shared.SiteID(query.Get("siteId"))
	if query.Has("state") {
		state, err := count.ParseState(query.Get("state"))
		if err != nil {
			writeProblem(w, http.StatusBadRequest, problemInvalidCountTaskState, err.Error(), r.URL.Path)
			return q, false
		}
		q.State = state
	}
	if v := query.Get("binId"); v != "" {
		bin, err := shared.NewBinId(v)
		if err != nil {
			writeError(w, r, err)
			return q, false
		}
		q.BinID = bin
	}
	return q, true
}

func (s *Server) handleListCountTasks(w http.ResponseWriter, r *http.Request) {
	limit, pos, ok := pageParams(w, r, "siteId", "binId", "state")
	if !ok {
		return
	}
	after, err := countTaskAfter(pos)
	if err != nil {
		writeInvalidCursor(w, r)
		return
	}
	q, ok := countTaskQuery(w, r)
	if !ok {
		return
	}
	q.After, q.Limit = after, page.FetchSize(limit)
	tasks, err := s.CountTasks.List(r.Context(), q)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, pageOf(tasks, limit, countTaskPosition, toCountTaskResponse))
}

func (s *Server) handleGetCountTask(w http.ResponseWriter, r *http.Request) {
	t, err := s.CountTasks.Get(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toCountTaskResponse(t))
}

// handleRaiseCountTask backs POST /count-tasks: 201 with the new MANUAL task,
// or 200 with the bin's task when one is already open.
func (s *Server) handleRaiseCountTask(w http.ResponseWriter, r *http.Request) {
	var req raiseCountTaskRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	bin, err := shared.NewBinId(req.BinID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	cmd := usecases.RaiseCountTaskCommand{BinID: bin, Blind: req.Blind}
	if req.SKU != "" {
		if cmd.SKU, err = shared.NewSKU(req.SKU); err != nil {
			writeError(w, r, err)
			return
		}
	}
	if req.DueAt != nil {
		cmd.DueAt = req.DueAt.UTC()
	}
	t, created, err := s.CountTasks.Raise(r.Context(), cmd)
	if err != nil {
		writeError(w, r, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, toCountTaskResponse(t))
}

func observationsOf(req countObservationsRequest) ([]usecases.CountObservation, error) {
	out := make([]usecases.CountObservation, 0, len(req.Observations))
	for _, o := range req.Observations {
		bin, err := shared.NewBinId(o.BinID)
		if err != nil {
			return nil, err
		}
		if o.ObservedQuantity == nil {
			return nil, usecases.ErrInvalidCountObservation
		}
		qty, err := shared.NewQuantity(*o.ObservedQuantity)
		if err != nil {
			return nil, err
		}
		out = append(out, usecases.CountObservation{BinID: bin, Observed: qty})
	}
	return out, nil
}

// handlePostCountObservations backs POST /count-observations: compare, list the
// differences only, never adjust.
func (s *Server) handlePostCountObservations(w http.ResponseWriter, r *http.Request) {
	var req countObservationsRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	observations, err := observationsOf(req)
	if err != nil {
		writeError(w, r, err)
		return
	}
	exceptions, err := s.CountTasks.Observe(r.Context(), observations)
	if err != nil {
		writeError(w, r, err)
		return
	}
	out := countObservationsResponse{Exceptions: make([]countExceptionResponse, 0, len(exceptions))}
	for _, e := range exceptions {
		out.Exceptions = append(out.Exceptions, countExceptionResponse{BinID: e.BinID.String(), CountTaskID: e.CountTaskID})
	}
	writeJSON(w, http.StatusOK, out)
}
