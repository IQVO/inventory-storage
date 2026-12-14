package usecases

import (
	"context"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// CountLine is one SKU's share of a bin-wide cycle count: the optional
// breakdown that lets an overage name the stock it found (ADR 0057). OwnerRef
// is empty for fleet-owned stock.
type CountLine struct {
	SKU      shared.SKU
	OwnerRef shared.OwnerRef
	Counted  shared.Quantity
}

// lineKey identifies the stock a line or a unit stands for.
type lineKey struct {
	sku   shared.SKU
	owner shared.OwnerRef
}

// validateCountLines checks the breakdown of a count before anything is read:
// no (sku, owner) twice, and the lines add up to the counted quantity. An
// absent breakdown is valid.
func validateCountLines(counted shared.Quantity, lines []CountLine) error {
	if len(lines) == 0 {
		return nil
	}
	seen := make(map[lineKey]struct{}, len(lines))
	sum := 0
	for _, l := range lines {
		k := lineKey{l.SKU, l.OwnerRef}
		if _, dup := seen[k]; dup {
			return ErrDuplicateCountLine
		}
		seen[k] = struct{}{}
		sum += l.Counted.Int()
	}
	if sum != counted.Int() {
		return ErrCountLinesMismatch
	}
	return nil
}

// overageShare is the part of a bin's surplus attributed to one (sku, owner);
// both are empty when the count carried no breakdown.
type overageShare struct {
	key lineKey
	qty shared.Quantity
}

// overageShares splits the bin-wide surplus total. Without lines it is one
// share naming no SKU. With lines, each line that counted more than the system
// holds of its (sku, owner) claims its excess, in line order, trimmed so the
// shares never add up to more than total (a line that counted less than the
// system holds is a shortfall the bin-wide rule already settled). Because the
// lines add up to the counted quantity, the excesses always cover total.
func overageShares(locatable []*stock.StockUnit, lines []CountLine, total shared.Quantity) []overageShare {
	if len(lines) == 0 {
		return []overageShare{{qty: total}}
	}
	system := make(map[lineKey]int, len(locatable))
	for _, u := range locatable {
		system[lineKey{u.SKU(), u.OwnerRef()}] += u.Quantity().Int()
	}
	remaining := total.Int()
	var shares []overageShare
	for _, l := range lines {
		k := lineKey{l.SKU, l.OwnerRef}
		excess := l.Counted.Int() - system[k]
		if excess <= 0 || remaining == 0 {
			continue
		}
		take := min(excess, remaining)
		shares = append(shares, overageShare{key: k, qty: shared.Quantity(take)})
		remaining -= take
	}
	return shares
}

// recordOverages persists one OPEN CountOverage per share of the surplus, all
// linked to one count id, in the count's transaction (ADR 0057). Without an
// Overages repo nothing is recorded: the count reports the discrepancy only.
func (uc *RunCycleCount) recordOverages(ctx context.Context, now time.Time, binID shared.BinId, locatable []*stock.StockUnit, lines []CountLine, total shared.Quantity) (string, []*stock.CountOverage, error) {
	if uc.Overages == nil {
		return "", nil, nil
	}
	countID, err := uc.Overages.NextCountID(ctx)
	if err != nil {
		return "", nil, err
	}
	var out []*stock.CountOverage
	for _, share := range overageShares(locatable, lines, total) {
		id, err := uc.Overages.NextID(ctx)
		if err != nil {
			return "", nil, err
		}
		o, err := stock.NewCountOverage(id, stock.OverageSource{
			CountID: countID, BinID: binID, SKU: share.key.sku, OwnerRef: share.key.owner, Quantity: share.qty,
		}, now)
		if err != nil {
			return "", nil, err
		}
		if err := uc.Overages.Save(ctx, o); err != nil {
			return "", nil, err
		}
		out = append(out, o)
	}
	return countID, out, nil
}
