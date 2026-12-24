package http

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/claudioed/inventory-storage/internal/adapters/inbound/http/page"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// --- cycle-count overages (ADR 0057) -------------------------------------------

type overageDecisionRequest struct {
	Decision string `json:"decision"`
	// SKU identifies the counted stock when the count named none; REJECT ignores it.
	SKU  string `json:"sku"`
	Note string `json:"note"`
}

type countOverageResponse struct {
	ID          string `json:"id"`
	CountID     string `json:"countId"`
	BinID       string `json:"binId"`
	SKU         string `json:"sku,omitempty"`
	OwnerRef    string `json:"ownerRef,omitempty"`
	Quantity    int    `json:"quantity"`
	State       string `json:"state"`
	DetectedAt  string `json:"detectedAt"`
	DecidedAt   string `json:"decidedAt,omitempty"`
	Note        string `json:"note,omitempty"`
	StockUnitID string `json:"stockUnitId,omitempty"`
}

func toCountOverageResponse(o *stock.CountOverage) countOverageResponse {
	out := countOverageResponse{
		ID: o.ID(), CountID: o.CountID(), BinID: o.BinID().String(), SKU: o.SKU().String(), OwnerRef: o.OwnerRef().String(),
		Quantity: o.Quantity().Int(), State: string(o.State()), DetectedAt: o.DetectedAt().UTC().Format(timeFormat),
		Note: o.Note(), StockUnitID: o.StockUnitID(),
	}
	if !o.DecidedAt().IsZero() {
		out.DecidedAt = o.DecidedAt().UTC().Format(timeFormat)
	}
	return out
}

// overagePosition is the keyset position of an overage in GET /count-overages:
// its detection instant (UTC, RFC 3339 with nanoseconds) and id.
func overagePosition(o *stock.CountOverage) page.Position {
	return page.Position{Sort: o.DetectedAt().UTC().Format(time.RFC3339Nano), ID: o.ID()}
}

// overageAfter turns a decoded cursor into the repository's keyset position; a
// cursor whose sort key is not a timestamp is invalid.
func overageAfter(pos *page.Position) (*stock.OveragePageAfter, error) {
	if pos == nil {
		return nil, nil
	}
	detectedAt, err := time.Parse(time.RFC3339Nano, pos.Sort)
	if err != nil {
		return nil, page.ErrInvalidCursor
	}
	return &stock.OveragePageAfter{DetectedAt: detectedAt, ID: pos.ID}, nil
}

// overageQuery reads the state and binId filters. On a bad value it has already
// written the 400 problem and reports ok == false. An absent filter means any.
func overageQuery(w http.ResponseWriter, r *http.Request) (q stock.OverageQuery, ok bool) {
	query := r.URL.Query()
	// state is an enum: a parameter that is present but empty violates the
	// schema and is a 400, not "absent".
	if query.Has("state") {
		state, err := stock.ParseOverageState(query.Get("state"))
		if err != nil {
			writeProblem(w, http.StatusBadRequest, problemInvalidOverageState, err.Error(), r.URL.Path)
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

// handleListCountOverages backs GET /count-overages: one keyset page, {items,
// nextCursor}, of the overages cycle counts found, oldest first, filtered by
// state and bin.
func (s *Server) handleListCountOverages(w http.ResponseWriter, r *http.Request) {
	limit, pos, ok := pageParams(w, r, "state", "binId")
	if !ok {
		return
	}
	after, err := overageAfter(pos)
	if err != nil {
		writeInvalidCursor(w, r)
		return
	}
	q, ok := overageQuery(w, r)
	if !ok {
		return
	}
	q.After, q.Limit = after, page.FetchSize(limit)
	overages, err := s.ListCountOverages.Execute(r.Context(), q)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, pageOf(overages, limit, overagePosition, toCountOverageResponse))
}

// handleGetCountOverage backs GET /count-overages/{id}: an overage still open
// or already decided (its state and note are the audit trail).
func (s *Server) handleGetCountOverage(w http.ResponseWriter, r *http.Request) {
	o, err := s.ListCountOverages.Get(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toCountOverageResponse(o))
}

// handlePostCountOverageDecision backs POST /count-overages/{id}/decisions:
// APPROVE books the surplus as a stock unit, REJECT books nothing. 200 with the
// settled overage; a second decision on it is 409 count-overage-closed.
func (s *Server) handlePostCountOverageDecision(w http.ResponseWriter, r *http.Request) {
	var req overageDecisionRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	decision, err := stock.ParseOverageDecision(req.Decision)
	if err != nil {
		writeError(w, r, err)
		return
	}
	var sku shared.SKU
	if req.SKU != "" {
		if sku, err = shared.NewSKU(req.SKU); err != nil {
			writeError(w, r, err)
			return
		}
	}
	o, err := s.ReconcileCountOverage.Execute(r.Context(), usecases.ReconcileCountOverageCommand{
		OverageID: chi.URLParam(r, "id"), Decision: decision, SKU: sku, Note: req.Note,
	})
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toCountOverageResponse(o))
}
