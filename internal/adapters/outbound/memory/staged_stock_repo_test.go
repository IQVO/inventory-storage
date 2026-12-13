package memory_test

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/ports/portstest"
)

func TestStagedStockRepo_Contract(t *testing.T) {
	portstest.StagedStockRepoContract(t, memory.NewStagedStockRepo())
}
