package main_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"

	"github.com/cucumber/godog"
	kafkago "github.com/segmentio/kafka-go"

	inboundhttp "github.com/claudioed/inventory-storage/internal/adapters/inbound/http"
	inboundkafka "github.com/claudioed/inventory-storage/internal/adapters/inbound/kafka"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// Steps of features/count_programme.feature (ADR 0063): the real REST routes
// over in-memory count repositories, with the level emitter wired into the pick
// so LOW_AFTER_PICK fires as it does in cmd/inventory.
type countWorld struct {
	uc       *usecases.CountTasks
	exact    func()
	consumer *inboundkafka.TaskCompletedConsumer
	// delivered is the last floor count, for a redelivery.
	delivered kafkago.Message
}

func (w *world) wireCounts(s *inboundhttp.Server) {
	uc := &usecases.CountTasks{
		Tasks: memory.NewCountTaskRepo(w.locations), Policies: memory.NewCountPolicyRepo(),
		Locations: w.locations, Stock: w.stock, Events: w.publisher, Clock: w.clock,
	}
	s.CountTasks = uc
	s.RunCycleCount.Tasks = uc
	ledger := memory.NewBinLevelLedger(w.stock)
	uc.Versions = ledger
	s.ConfirmPick.Levels = &usecases.BinLevelEmitter{
		Ledger: ledger, Locations: w.locations, Events: w.publisher, Clock: w.clock, Counts: uc,
	}
	consumer := &inboundkafka.TaskCompletedConsumer{Logger: slog.Default(), Count: &usecases.ApplyCountTask{
		Count: s.RunCycleCount, Tasks: uc, ProcessedEvents: memory.NewProcessedEventRepo(),
	}, ShortPick: &usecases.ApplyPickShort{Tasks: uc, ProcessedEvents: memory.NewProcessedEventRepo(), Book: &usecases.BookShortPick{
		Stock: w.stock, Locations: w.locations, Reservations: s.ConfirmPick.Reservations,
		Allocations: s.ConfirmPick.Reservations.(ports.AllocationReassigner),
		Events:      w.publisher, Clock: w.clock, Levels: s.ConfirmPick.Levels,
	}}}
	w.counts = countWorld{uc: uc, consumer: consumer, exact: func() {
		uc.ExactShortfall, s.RunCycleCount.ExactShortfall = true, true
	}}
}

type countTaskBody struct {
	ID      string `json:"id"`
	BinID   string `json:"binId"`
	Reason  string `json:"reason"`
	State   string `json:"state"`
	Outcome string `json:"outcome"`
	Blind   bool   `json:"blind"`
}

// theFloorCounts delivers fulfillment-execution's TaskCompleted for the bin's
// OPEN count task.
func (w *world) theFloorCounts(ctx context.Context, counted int, bin string) error {
	tasks, err := w.countTasksOf(ctx, bin, "OPEN")
	if err != nil || len(tasks) != 1 {
		return fmt.Errorf("expected one OPEN task in %q, got %+v (%w)", bin, tasks, err)
	}
	value, err := json.Marshal(map[string]any{
		"specversion": "1.0", "id": "ce-" + tasks[0].ID, "source": "/warehouse/fulfillment-execution",
		"type": "com.warehouse.wes.fulfillment-execution.task.TaskCompleted", "subject": "task-1",
		"time": "2026-08-21T22:00:00Z", "datacontenttype": "application/json",
		"dataschema": "urn:warehouse:fulfillment-execution:events:TaskCompleted:v1",
		"data": map[string]any{
			"task_id": "task-1", "task_type": "COUNT", "count_ref": tasks[0].ID, "counted_quantity": counted, "from_bin": bin,
		},
	})
	if err != nil {
		return err
	}
	w.counts.delivered = kafkago.Message{Value: value}
	return w.counts.consumer.Handle(ctx, w.counts.delivered)
}

func (w *world) theFloorCountIsDeliveredAgain(ctx context.Context) error {
	return w.counts.consumer.Handle(ctx, w.counts.delivered)
}

// aShortPickIsReported delivers fulfillment-execution's PickShortReported.
func (w *world) aShortPickIsReported(ctx context.Context, sku, bin string) error {
	return w.deliverShortPick(ctx, map[string]any{"task_id": "task-1", "sku": sku, "bin": bin, "reason": "INSUFFICIENT", "picked_quantity": 4})
}

// aShortPickOfOrderIsReported is a report that names its order, so the units
// picked can be booked (ADR 0068).
func (w *world) aShortPickOfOrderIsReported(ctx context.Context, picked int, sku, order, bin string) error {
	return w.deliverShortPick(ctx, map[string]any{
		"task_id": "task-1", "sku": sku, "bin": bin, "reason": "INSUFFICIENT", "picked_quantity": picked, "order_ref": order,
	})
}

func (w *world) deliverShortPick(ctx context.Context, data map[string]any) error {
	value, err := json.Marshal(map[string]any{
		"specversion": "1.0", "id": "ce-short-1", "source": "/warehouse/fulfillment-execution",
		"type": "com.warehouse.wes.fulfillment-execution.task.PickShortReported", "subject": "task-1",
		"time": "2026-08-21T22:00:00Z", "datacontenttype": "application/json",
		"dataschema": "urn:warehouse:fulfillment-execution:events:PickShortReported:v1",
		"data":       data,
	})
	if err != nil {
		return err
	}
	w.counts.delivered = kafkago.Message{Value: value}
	return w.counts.consumer.Handle(ctx, w.counts.delivered)
}

func (w *world) countTasksOf(ctx context.Context, bin, state string) ([]countTaskBody, error) {
	var page struct {
		Items []countTaskBody `json:"items"`
	}
	err := w.getJSON(ctx, "/count-tasks?binId="+bin+"&state="+state, &page)
	return page.Items, err
}

func (w *world) iSetTheCountPolicy(ctx context.Context, site string, doc *godog.DocString) error {
	var body map[string]any
	if err := json.Unmarshal([]byte(doc.Content), &body); err != nil {
		return err
	}
	return w.record(ctx, http.MethodPut, "/count-policies/"+site, body)
}

func (w *world) iAskForACount(ctx context.Context, bin string) error {
	return w.record(ctx, http.MethodPost, "/count-tasks", map[string]any{"binId": bin})
}

func (w *world) iObserve(ctx context.Context, qty int, bin string) error {
	return w.record(ctx, http.MethodPost, "/count-observations",
		map[string]any{"observations": []map[string]any{{"binId": bin, "observedQuantity": qty}}})
}

func (w *world) theObservationReports(n int) error {
	var out struct {
		Exceptions []struct {
			BinID string `json:"binId"`
		} `json:"exceptions"`
	}
	if err := w.decode(&out); err != nil {
		return err
	}
	if len(out.Exceptions) != n {
		return fmt.Errorf("expected %d exception(s), got %+v", n, out.Exceptions)
	}
	return nil
}

func (w *world) binHasCountTasks(ctx context.Context, bin string, n int, state, reason string) error {
	tasks, err := w.countTasksOf(ctx, bin, state)
	if err != nil {
		return err
	}
	matching := slices.DeleteFunc(tasks, func(t countTaskBody) bool { return reason != "" && t.Reason != reason })
	if len(matching) != n {
		return fmt.Errorf("expected %d %s %s task(s) in %q, got %+v", n, state, reason, bin, matching)
	}
	return nil
}

func (w *world) theCompletedTaskOutcome(ctx context.Context, bin, outcome string) error {
	tasks, err := w.countTasksOf(ctx, bin, "COMPLETED")
	if err != nil {
		return err
	}
	if len(tasks) != 1 || tasks[0].Outcome != outcome {
		return fmt.Errorf("expected one completed task with outcome %s, got %+v", outcome, tasks)
	}
	return nil
}

func (w *world) countEventsPublished(n int, name string) error {
	got := 0
	for _, e := range w.publisher.Events() {
		if e.EventName() == name {
			got++
		}
	}
	if got != n {
		return fmt.Errorf("expected %d %s event(s), got %d", n, name, got)
	}
	return nil
}

func (w *world) theCadenceSweepRuns(ctx context.Context) error {
	_, err := w.counts.uc.SweepCadence(ctx)
	return err
}

func (w *world) binIsAtSite(ctx context.Context, bin, site string) error {
	b, err := w.locations.FindByID(ctx, shared.BinId(bin))
	if err != nil || b == nil {
		return fmt.Errorf("bin %q was not found (lookup error: %w)", bin, err)
	}
	if b.EffectiveSite().String() != site {
		return fmt.Errorf("bin %q is at site %q", bin, b.EffectiveSite())
	}
	return nil
}

func (w *world) registerCountSteps(sc *godog.ScenarioContext) {
	sc.Step(`^the count programme may run automatic triggers$`, func() { w.counts.exact() })
	sc.Step(`^I set the count policy of site "([^"]*)" to:$`, w.iSetTheCountPolicy)
	sc.Step(`^I ask for a count of Bin "([^"]*)"$`, w.iAskForACount)
	sc.Step(`^(\d+) eaches are observed in Bin "([^"]*)"$`, w.iObserve)
	sc.Step(`^the observation reports (\d+) exceptions?$`, w.theObservationReports)
	sc.Step(`^Bin "([^"]*)" has (\d+) (OPEN|COMPLETED) count tasks?$`, func(ctx context.Context, bin string, n int, state string) error {
		return w.binHasCountTasks(ctx, bin, n, state, "")
	})
	sc.Step(`^Bin "([^"]*)" has (\d+) (OPEN|COMPLETED) count tasks? for "([^"]*)"$`, w.binHasCountTasks)
	sc.Step(`^the count task of Bin "([^"]*)" completed with outcome "([^"]*)"$`, w.theCompletedTaskOutcome)
	sc.Step(`^(\d+) "([^"]*)" events? (?:was|were) published$`, w.countEventsPublished)
	sc.Step(`^the count cadence sweep runs$`, w.theCadenceSweepRuns)
	sc.Step(`^the floor counts (\d+) in Bin "([^"]*)"$`, w.theFloorCounts)
	sc.Step(`^the floor count is delivered again$`, w.theFloorCountIsDeliveredAgain)
	sc.Step(`^a short pick of SKU "([^"]*)" is reported for Bin "([^"]*)"$`, w.aShortPickIsReported)
	sc.Step(`^a short pick with (\d+) picked of SKU "([^"]*)" for order "([^"]*)" is reported for Bin "([^"]*)"$`, w.aShortPickOfOrderIsReported)
	sc.Step(`^the short pick is delivered again$`, w.theFloorCountIsDeliveredAgain)
	sc.Step(`^Bin "([^"]*)" is at site "([^"]*)"$`, w.binIsAtSite)
}
