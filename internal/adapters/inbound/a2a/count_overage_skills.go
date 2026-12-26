package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// Skill ids of the count-overage pair (ADR 0057), named like the MCP tools they
// are derived from.
const (
	skillListCountOverages     = "list_count_overages"
	skillReconcileCountOverage = "reconcile_count_overage"
)

type listCountOveragesArgs struct {
	State string `json:"state"`
	BinId string `json:"binId"`
}

type reconcileCountOverageArgs struct {
	OverageID string `json:"overageId"`
	Decision  string `json:"decision"`
	SKU       string `json:"sku"`
	Note      string `json:"note"`
}

// countOverage is the DTO of one count overage, the same fields the MCP tools
// of the same names return.
type countOverage struct {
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

func toCountOverage(o *stock.CountOverage) countOverage {
	v := countOverage{
		ID: o.ID(), CountID: o.CountID(), BinID: o.BinID().String(), SKU: o.SKU().String(), OwnerRef: o.OwnerRef().String(),
		Quantity: o.Quantity().Int(), State: string(o.State()), DetectedAt: o.DetectedAt().UTC().Format(time.RFC3339),
		Note: o.Note(), StockUnitID: o.StockUnitID(),
	}
	if !o.DecidedAt().IsZero() {
		v.DecidedAt = o.DecidedAt().UTC().Format(time.RFC3339)
	}
	return v
}

func problemSkillNotConfigured(skill string) *problem {
	return &problem{
		Type: problemTypeBase + "skill-not-configured", Title: "Skill not configured",
		Detail: fmt.Sprintf("skill %q is not configured on this agent", skill), Status: http.StatusServiceUnavailable,
	}
}

// listCountOverages is the read skill: the overages cycle counts found, OPEN by
// default, through the same ListCountOverages use case as the MCP tool of the
// same name and GET /count-overages.
func (d Deps) listCountOverages(ctx context.Context, rawArgs json.RawMessage) (skillResult, *problem) {
	if d.ListCountOverages == nil {
		return skillResult{}, problemSkillNotConfigured(skillListCountOverages)
	}
	var args listCountOveragesArgs
	if err := decodeStrict(rawArgs, &args); err != nil {
		return skillResult{}, problemInvalidArgument(fmt.Errorf("arguments: %w", err))
	}
	q := stock.OverageQuery{State: stock.OverageOpen}
	if s := strings.TrimSpace(args.State); s != "" {
		state, err := stock.ParseOverageState(s)
		if err != nil {
			return skillResult{}, problemInvalidArgument(err)
		}
		q.State = state
	}
	if b := strings.TrimSpace(args.BinId); b != "" {
		bin, err := shared.NewBinId(b)
		if err != nil {
			return skillResult{}, problemFromUseCase(ctx, err)
		}
		q.BinID = bin
	}
	overages, err := d.ListCountOverages.Execute(ctx, q)
	if err != nil {
		return skillResult{}, problemFromUseCase(ctx, err)
	}
	items := make([]countOverage, 0, len(overages))
	for _, o := range overages {
		items = append(items, toCountOverage(o))
	}
	return skillResult{
		data:    skillDTO{CountOverages: &items},
		summary: fmt.Sprintf("%d count overage(s) in state %s", len(items), q.State),
	}, nil
}

// reconcileCountOverage is the state-changing delegation of the pair: it
// decides one overage through the same ReconcileCountOverage use case REST and
// MCP use, so the capacity, site, hazmat and segregation rules and the
// transactional outbox behave identically regardless of caller.
func (d Deps) reconcileCountOverage(ctx context.Context, rawArgs json.RawMessage) (skillResult, *problem) {
	if d.ReconcileCountOverage == nil {
		return skillResult{}, problemSkillNotConfigured(skillReconcileCountOverage)
	}
	var args reconcileCountOverageArgs
	if err := decodeStrict(rawArgs, &args); err != nil {
		return skillResult{}, problemInvalidArgument(fmt.Errorf("arguments: %w", err))
	}
	if strings.TrimSpace(args.OverageID) == "" {
		return skillResult{}, problemInvalidArgument(errors.New("overageId is required"))
	}
	decision, err := stock.ParseOverageDecision(args.Decision)
	if err != nil {
		return skillResult{}, problemFromUseCase(ctx, err)
	}
	var sku shared.SKU
	if s := strings.TrimSpace(args.SKU); s != "" {
		if sku, err = shared.NewSKU(s); err != nil {
			return skillResult{}, problemFromUseCase(ctx, err)
		}
	}
	o, err := d.ReconcileCountOverage.Execute(ctx, usecases.ReconcileCountOverageCommand{
		OverageID: args.OverageID, Decision: decision, SKU: sku, Note: args.Note,
	})
	if err != nil {
		return skillResult{}, problemFromUseCase(ctx, err)
	}
	dto := toCountOverage(o)
	return skillResult{
		data:    skillDTO{CountOverage: &dto},
		summary: fmt.Sprintf("count overage %s is %s", dto.ID, dto.State),
	}, nil
}
