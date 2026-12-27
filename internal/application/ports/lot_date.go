package ports

import "context"

// LotDatePart names the part of a container's label text that stock could not
// take. The values are wire-stable: they are a metric attribute and a log field.
type LotDatePart string

const (
	// LotDatePartLot: the lot is not one a stock unit can carry.
	LotDatePartLot LotDatePart = "lot"
	// LotDatePartExpiry: the expiry is not a calendar date.
	LotDatePartExpiry LotDatePart = "expiry"
)

// LotDateMetrics counts the containers whose lot or expiry text stock could not
// take (inventory.container_lot_date_unusable). Nil = not instrumented.
type LotDateMetrics interface {
	ContainerLotDateUnusable(ctx context.Context, part LotDatePart)
}
