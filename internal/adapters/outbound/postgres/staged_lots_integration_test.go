//go:build integration

package postgres_test

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/testsupport/repocontract"
)

func TestStagedStockRepo_LotsContract(t *testing.T) {
	repocontract.StagedLotsContract(t, postgres.NewStagedStockRepo(outboxDB(t)))
}

func TestShelfLifeRuleRepo_Contract(t *testing.T) {
	repocontract.ShelfLifeRuleRepoContract(t, postgres.NewShelfLifeRuleRepo(outboxDB(t)))
}
