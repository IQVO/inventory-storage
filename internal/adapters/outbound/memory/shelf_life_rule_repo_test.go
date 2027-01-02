package memory_test

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/testsupport/repocontract"
)

func TestShelfLifeRuleRepo_Contract(t *testing.T) {
	repocontract.ShelfLifeRuleRepoContract(t, memory.NewShelfLifeRuleRepo())
}

func TestStagedStockRepo_LotsContract(t *testing.T) {
	repocontract.StagedLotsContract(t, memory.NewStagedStockRepo())
}
