package usecases

import (
	"context"
	"errors"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// ErrLocationOutOfService: stock was sent into a bin facility-layout has
// taken out of service for a while (ADR 0060). The bin comes back, so a
// retry after its return succeeds.
var ErrLocationOutOfService = errors.New("the location is out of service")

// refuseOutOfService refuses stock entering bin while facility-layout has it
// out of service (ADR 0060). A nil lookup or an unseen bin allows it: in
// service is the default, as an unknown classification fails open (ADR 0013).
// Stock already in the bin is not touched: it stays booked, reservable and
// movable out.
func refuseOutOfService(ctx context.Context, services ports.BinServiceLookup, bin shared.BinId) error {
	if services == nil {
		return nil
	}
	out, err := services.OutOfService(ctx, bin)
	if err != nil {
		return err
	}
	if out {
		return ErrLocationOutOfService
	}
	return nil
}
