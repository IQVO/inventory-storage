package mcp

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// errCountOveragesNotWired is returned when the composition root did not wire
// the count-overage use cases (Deps.ListCountOverages or ReconcileCountOverage
// is nil).
var errCountOveragesNotWired = errors.New("count-overage reconciliation is not configured on this server")

// --- list_count_overages (read, authority L1, ADR 0057) -------------------------

type listCountOveragesInput struct {
	State string `json:"state,omitempty" jsonschema:"only overages in this state: OPEN (the default, the ones awaiting a decision), APPROVED or REJECTED"`
	BinId string `json:"binId,omitempty" jsonschema:"only the overages found in this bin"`
}

type listCountOveragesOutput struct {
	Items []countOverageView `json:"items"`
}

// countOverageView is the tool-boundary DTO of one count overage.
type countOverageView struct {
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

func toCountOverageView(o *stock.CountOverage) countOverageView {
	v := countOverageView{
		ID: o.ID(), CountID: o.CountID(), BinID: o.BinID().String(), SKU: o.SKU().String(), OwnerRef: o.OwnerRef().String(),
		Quantity: o.Quantity().Int(), State: string(o.State()), DetectedAt: o.DetectedAt().UTC().Format(time.RFC3339),
		Note: o.Note(), StockUnitID: o.StockUnitID(),
	}
	if !o.DecidedAt().IsZero() {
		v.DecidedAt = o.DecidedAt().UTC().Format(time.RFC3339)
	}
	return v
}

func (d Deps) listCountOverages(ctx context.Context, in listCountOveragesInput) (listCountOveragesOutput, error) {
	if d.ListCountOverages == nil {
		return listCountOveragesOutput{}, errCountOveragesNotWired
	}
	q := stock.OverageQuery{State: stock.OverageOpen}
	if s := strings.TrimSpace(in.State); s != "" {
		state, err := stock.ParseOverageState(s)
		if err != nil {
			return listCountOveragesOutput{}, err
		}
		q.State = state
	}
	if b := strings.TrimSpace(in.BinId); b != "" {
		bin, err := shared.NewBinId(b)
		if err != nil {
			return listCountOveragesOutput{}, err
		}
		q.BinID = bin
	}
	overages, err := d.ListCountOverages.Execute(ctx, q)
	if err != nil {
		return listCountOveragesOutput{}, err
	}
	out := listCountOveragesOutput{Items: make([]countOverageView, 0, len(overages))}
	for _, o := range overages {
		out.Items = append(out.Items, toCountOverageView(o))
	}
	return out, nil
}

// --- reconcile_count_overage (write, authority L3, ADR 0057) --------------------

type reconcileCountOverageInput struct {
	OverageID string `json:"overageId" jsonschema:"the id of the count overage to decide, from list_count_overages"`
	Decision  string `json:"decision" jsonschema:"APPROVE books the surplus as a stock unit in the counted bin; REJECT books nothing"`
	SKU       string `json:"sku,omitempty" jsonschema:"the SKU of the counted stock; required to APPROVE an overage whose count named no SKU"`
	Note      string `json:"note,omitempty" jsonschema:"why the decision was taken, at most 500 characters"`
}

func (d Deps) reconcileCountOverage(ctx context.Context, in reconcileCountOverageInput) (countOverageView, error) {
	if d.ReconcileCountOverage == nil {
		return countOverageView{}, errCountOveragesNotWired
	}
	if strings.TrimSpace(in.OverageID) == "" {
		return countOverageView{}, errors.New("overageId is required")
	}
	decision, err := stock.ParseOverageDecision(in.Decision)
	if err != nil {
		return countOverageView{}, err
	}
	var sku shared.SKU
	if s := strings.TrimSpace(in.SKU); s != "" {
		if sku, err = shared.NewSKU(s); err != nil {
			return countOverageView{}, err
		}
	}
	o, err := d.ReconcileCountOverage.Execute(ctx, usecases.ReconcileCountOverageCommand{
		OverageID: in.OverageID, Decision: decision, SKU: sku, Note: in.Note,
	})
	if err != nil {
		return countOverageView{}, err
	}
	return toCountOverageView(o), nil
}

// registerCountOverageTools adds the read list and the write decision. The
// write is L3: a human confirmation sits between the proposal (the OPEN
// overage a count recorded) and the call, exactly as for a held-stock
// disposition, which stays a REST decision (ADR 0052).
func (d Deps) registerCountOverageTools(server *mcp.Server) {
	addTool(server, &mcp.Tool{
		Name:        "list_count_overages",
		Description: "List the surplus cycle counts found: more physically present in a bin than the records say, oldest first. An overage is a claim awaiting a decision, never usable stock. Defaults to the OPEN ones; filter by state (OPEN, APPROVED, REJECTED) and bin. Read-only.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		Meta:        authorityMeta(authorityL1),
	}, d.listCountOverages)

	destructive := true
	addTool(server, &mcp.Tool{
		Name:        "reconcile_count_overage",
		Description: "Decide a cycle-count overage: APPROVE books the surplus as a loose stock unit in the counted bin (same site, capacity, hazmat and segregation rules as a stow; supply the SKU when the count named none), REJECT books nothing. Final: a decided overage answers count-overage-closed. Requires human confirmation.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: &destructive, IdempotentHint: false},
		Meta:        authorityMeta(authorityL3),
	}, d.reconcileCountOverage)
}
