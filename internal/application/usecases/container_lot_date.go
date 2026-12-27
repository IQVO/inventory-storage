package usecases

import (
	"context"
	"log/slog"
	"strings"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/container"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// UnusableLotDates reports the label text of a container that stock could not
// take (ADR 0065). The text never refuses an operation, so this warning and
// counter are the only place the loss shows. A nil *UnusableLotDates reports
// nothing.
type UnusableLotDates struct {
	Logger *slog.Logger
	// Metrics counts each unusable part. Optional.
	Metrics ports.LotDateMetrics
}

// containerLotDate reads the LotDate of c's goods from the text its label
// carried. Lot and expiry are read separately: one that a stock unit cannot
// carry is left out and named in unusable, and the other is kept.
func containerLotDate(c *container.Container) (d stock.LotDate, unusable []ports.LotDatePart) {
	d, err := stock.NewLotDate(c.Lot(), "")
	if err != nil {
		unusable = append(unusable, ports.LotDatePartLot)
	}
	dated, err := stock.NewLotDate(d.Lot(), c.Expiry())
	if err != nil {
		return d, append(unusable, ports.LotDatePartExpiry)
	}
	return dated, unusable
}

// unitLotDate is the LotDate of a sealed case: its unit's own, or the one of
// its container when the unit is undated (it was stowed before units carried
// one). The container is not read, and nothing is unusable, for a dated unit.
func unitLotDate(unit *stock.StockUnit, c *container.Container) (stock.LotDate, []ports.LotDatePart) {
	if d := unit.LotDate(); !d.IsZero() {
		return d, nil
	}
	return containerLotDate(c)
}

// report warns about and counts the unusable parts of the container lpn, after
// the operation succeeded. The text itself is not logged.
func (u *UnusableLotDates) report(ctx context.Context, lpn string, unusable []ports.LotDatePart) {
	if u == nil {
		return
	}
	for _, part := range unusable {
		if u.Logger != nil {
			u.Logger.WarnContext(ctx, "container label text is not usable, stock is kept without it",
				"lpn", strings.ReplaceAll(strings.ReplaceAll(lpn, "\n", ""), "\r", ""), "part", string(part))
		}
		if u.Metrics != nil {
			u.Metrics.ContainerLotDateUnusable(ctx, part)
		}
	}
}
