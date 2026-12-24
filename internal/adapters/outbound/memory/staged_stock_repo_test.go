package memory_test

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/testsupport/repocontract"
)

func TestStagedStockRepo_Contract(t *testing.T) {
	repocontract.StagedStockRepoContract(t, memory.NewStagedStockRepo())
}
