package usecases_test

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

func declareShelfLife(t *testing.T, rules *memory.ShelfLifeRuleRepo, u usecases.ShelfLifeUpdate) usecases.ApplyOutcome {
	t.Helper()
	apply := &usecases.ApplyShelfLifeRule{Rules: rules, ProcessedEvents: memory.NewProcessedEventRepo()}
	outcome, err := apply.Execute(context.Background(), u)
	if err != nil {
		t.Fatal(err)
	}
	return outcome
}

func stagedLots(t *testing.T, w *stagedWorld) []stock.StagedLot {
	t.Helper()
	row, err := w.staged.Lock(context.Background(), "SKU-1", "")
	if err != nil {
		t.Fatal(err)
	}
	return row.Lots()
}

func datedBooker(w *stagedWorld, rules *memory.ShelfLifeRuleRepo) *usecases.BookInboundReceiptLine {
	return &usecases.BookInboundReceiptLine{
		Receive: w.receive, ProcessedEvents: memory.NewProcessedEventRepo(), ShelfLife: rules,
	}
}

func TestBookInboundReceiptLine_StagesTheDatesByTheProductsRule(t *testing.T) {
	line := usecases.InboundReceiptLine{
		SKU: "SKU-1", Quantity: 4, Condition: usecases.InboundConditionGood,
		Dates: stock.ReceivedDates{Lot: "L1", BestBefore: "2027-02-10", ProductionDate: "2027-01-01"},
	}
	for name, c := range map[string]struct {
		basis string
		want  string
	}{
		"best before basis":                 {"BEST_BEFORE", "2027-02-10"},
		"expiry basis: production + total":  {"EXPIRY", "2027-01-31"},
		"no rule known: the printed date":   {"", "2027-02-10"},
		"not date controlled: lot, no date": {"NONE", ""},
	} {
		w, rules := newStagedWorld(t), memory.NewShelfLifeRuleRepo()
		if c.basis != "" {
			u := usecases.ShelfLifeUpdate{EventID: "r1", SKU: "SKU-1", DateBasis: c.basis, TotalShelfLifeDays: 30, Version: 1}
			if c.basis == "NONE" {
				u.TotalShelfLifeDays = 0
			}
			declareShelfLife(t, rules, u)
		}
		l := line
		l.EventID = "e1"
		if _, err := datedBooker(w, rules).Execute(context.Background(), l); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		lots := stagedLots(t, w)
		if len(lots) != 1 || lots[0].Quantity != 4 || lots[0].LotDate.Lot() != "L1" || lots[0].LotDate.ExpiresOn() != c.want {
			t.Errorf("%s: staged %+v, want 4 of L1 / %q", name, lots, c.want)
		}
	}
}

func TestBookInboundReceiptLine_AnUndatedLineStagesNoLot(t *testing.T) {
	w := newStagedWorld(t)
	booker := datedBooker(w, memory.NewShelfLifeRuleRepo())
	l := usecases.InboundReceiptLine{EventID: "e1", SKU: "SKU-1", Quantity: 4, Condition: usecases.InboundConditionGood}
	if _, err := booker.Execute(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	if lots := stagedLots(t, w); len(lots) != 0 || w.stagedQty(t, "") != 4 {
		t.Fatalf("staged %d lots %+v, want 4 undated", w.stagedQty(t, ""), lots)
	}
}

type failingRules struct{ *memory.ShelfLifeRuleRepo }

var errRulesDown = errors.New("rules down")

func (failingRules) Find(context.Context, shared.SKU) (stock.ShelfLifeRule, bool, error) {
	return stock.ShelfLifeRule{}, false, errRulesDown
}

func TestBookInboundReceiptLine_ARuleReadFailureBooksNothing(t *testing.T) {
	w := newStagedWorld(t)
	booker := datedBooker(w, memory.NewShelfLifeRuleRepo())
	booker.ShelfLife = failingRules{}
	l := usecases.InboundReceiptLine{
		EventID: "e1", SKU: "SKU-1", Quantity: 4, Condition: usecases.InboundConditionGood,
		Dates: stock.ReceivedDates{Expiry: "2027-02-10"},
	}
	if _, err := booker.Execute(context.Background(), l); !errors.Is(err, errRulesDown) {
		t.Fatalf("got %v, want the read failure so the message is retried", err)
	}
	if w.stagedQty(t, "") != 0 {
		t.Fatalf("staged %d, want nothing", w.stagedQty(t, ""))
	}
}

func TestHoldInboundReceiptLine_TakesTheHeldLotFromTheStagedStock(t *testing.T) {
	w, rules := newStagedWorld(t), memory.NewShelfLifeRuleRepo()
	booker := datedBooker(w, rules)
	for _, l := range []usecases.InboundReceiptLine{
		{EventID: "e1", Dates: stock.ReceivedDates{Lot: "A", Expiry: "2027-01-10"}},
		{EventID: "e2", Dates: stock.ReceivedDates{Lot: "B", Expiry: "2027-03-10"}},
	} {
		l.SKU, l.Quantity, l.Condition = "SKU-1", 3, usecases.InboundConditionGood
		if _, err := booker.Execute(context.Background(), l); err != nil {
			t.Fatal(err)
		}
	}
	w.hold.ShelfLife = rules
	if _, err := w.hold.Execute(context.Background(), usecases.InboundReceiptHold{
		EventID: "h1", ReceiptID: "rcpt-1", LineNo: 1, SKU: "SKU-1", Quantity: 2, Reason: "QC_PENDING",
		Dates: stock.ReceivedDates{Lot: "A", Expiry: "2027-01-10"},
	}); err != nil {
		t.Fatal(err)
	}
	lots := stagedLots(t, w)
	if len(lots) != 2 || lots[0].Quantity != 1 || lots[1].Quantity != 3 {
		t.Fatalf("staged lots %+v, want 1 of A and 3 of B", lots)
	}
}

func TestApplyShelfLifeRule_NewerWinsAndBadRulesAreMalformed(t *testing.T) {
	rules := memory.NewShelfLifeRuleRepo()
	u := usecases.ShelfLifeUpdate{EventID: "a", SKU: "SKU-1", DateBasis: "EXPIRY", Version: 2}
	if got := declareShelfLife(t, rules, u); got != usecases.ClassificationApplied {
		t.Fatalf("first: %s", got)
	}
	u.EventID, u.DateBasis, u.Version = "b", "BEST_BEFORE", 2
	if got := declareShelfLife(t, rules, u); got != usecases.ClassificationStale {
		t.Fatalf("same version: %s", got)
	}
	rule, found, err := rules.Find(context.Background(), "SKU-1")
	if err != nil || !found || rule.Basis != stock.DateBasisExpiry {
		t.Fatalf("stored %+v %v %v", rule, found, err)
	}

	apply := &usecases.ApplyShelfLifeRule{Rules: rules, ProcessedEvents: memory.NewProcessedEventRepo()}
	again := usecases.ShelfLifeUpdate{EventID: "c", SKU: "SKU-1", DateBasis: "EXPIRY", Version: 3}
	if _, err := apply.Execute(context.Background(), again); err != nil {
		t.Fatal(err)
	}
	if got, err := apply.Execute(context.Background(), again); err != nil || got != usecases.ClassificationDuplicate {
		t.Fatalf("redelivery: %s %v", got, err)
	}
	for _, bad := range []usecases.ShelfLifeUpdate{
		{SKU: "SKU-1", DateBasis: "EXPIRY", Version: 4},
		{EventID: "d", SKU: "", DateBasis: "EXPIRY", Version: 4},
		{EventID: "e", SKU: "SKU-1", DateBasis: "SOON", Version: 4},
	} {
		if _, err := apply.Execute(context.Background(), bad); !errors.Is(err, usecases.ErrMalformedShelfLifeRule) {
			t.Fatalf("%+v: %v, want malformed", bad, err)
		}
	}
}
