package memory_test

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/testsupport/repocontract"
)

func TestStockRepo_LotDateContract(t *testing.T) {
	repocontract.StockLotDateContract(t, memory.NewStockRepo())
}
