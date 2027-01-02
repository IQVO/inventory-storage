package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	inboundkafka "github.com/claudioed/inventory-storage/internal/adapters/inbound/kafka"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/bootretry"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/system"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// dialBrokerTimeout bounds one boot-time probe of the Kafka bootstrap broker.
const dialBrokerTimeout = 10 * time.Second

// dialBroker opens and closes one connection to the first broker. A variable
// so the wiring tests can run without a broker.
var dialBroker = func(ctx context.Context, brokers []string) error {
	dialCtx, cancel := context.WithTimeout(ctx, dialBrokerTimeout)
	defer cancel()
	conn, err := kafkago.DialContext(dialCtx, "tcp", brokers[0])
	if err != nil {
		return err
	}
	return conn.Close()
}

// buildTaskCompletedConsumer wires the confirm-pick consumer (ADR 0035): it
// consumes fulfillment-execution's TaskCompleted (CloudEvents 1.0 on
// warehouse.fulfillment.events), counts each PICK task per order_ref and, when
// the LAST pick of the order completes, confirms every ACTIVE reservation of
// that order through ConfirmPick. The CloudEvents id claim, the pick counter
// and all confirmations (stock, bin, reservation, outbox rows) commit in ONE
// UnitOfWork transaction.
//
// The consumer ALWAYS runs: Postgres and Kafka are the only runtime (the
// real-wiring ADR). loadConfig already refused a missing DATABASE_URL,
// KAFKA_BROKERS or TASK_COMPLETED_CONSUMER_GROUP, and
// TASK_COMPLETED_CONSUMER_MODE is accepted only as unset or kafka; the claim
// and the confirmations are atomic through the Postgres UnitOfWork/outbox. The
// first dial of the broker runs under bootretry, like the other boot-time
// dials (ADR 0028).
//
// ctx is the shared inbound-consumer context (see run()), so shutdown's
// stopLookup cancel unblocks this loop too.
func buildTaskCompletedConsumer(
	ctx context.Context,
	logger *slog.Logger,
	cfg config,
	set adapterSet,
	metrics ports.PickConfirmationMetrics,
	locationTypes ports.BinLocationTypeLookup,
) (transferConsumerHandle, error) {
	if err := bootretry.Retry(ctx, logger, "dial fulfillment kafka brokers", func() error {
		return dialBroker(ctx, cfg.kafkaBrokers)
	}); err != nil {
		return noopTransferConsumer(), fmt.Errorf("failed to start the task-completed consumer: %w", err)
	}

	clock := system.Clock{}
	levels := set.levelEmitter(clock)
	processed := postgres.NewProcessedEventRepo(set.pool)
	confirm := &usecases.ConfirmPicksForOrder{
		Stock:        set.stock,
		Reservations: set.reservations,
		Events:       set.publisher,
		Clock:        clock,
		Confirm: &usecases.ConfirmPick{
			Stock: set.stock, Locations: set.locations, Reservations: set.reservations,
			Events: set.publisher, Clock: clock, UnitOfWork: set.uow, Levels: levels, Containers: set.containers,
		},
		ProcessedEvents: processed,
		PickProgress:    postgres.NewOrderPickProgressRepo(set.pool),
		UnitOfWork:      set.uow,
		Levels:          levels,
		Metrics:         metrics,
	}
	consumer := inboundkafka.NewTaskCompletedConsumer(cfg.kafkaBrokers, cfg.taskCompletedConsumerGroup, confirm, logger)
	// RELOCATE completions (ADR 0039) ride the same consumer, group and DLQ.
	consumer.Relocate = newApplyRelocationTask(set, clock, processed, locationTypes)
	// REPLENISH completions (ADR 0041) ride the same consumer, group and DLQ.
	consumer.Replenish = newApplyReplenishTask(set, clock, processed, locationTypes)
	// COUNT completions (ADR 0066) too, when COUNT_BOOKING_MODE=on.
	if cfg.countBooking {
		consumer.Count = newApplyCountTask(set, clock, processed)
	}
	// Short picks: the units taken are always booked (ADR 0068); the count
	// trigger (ADR 0067) still needs exact shortfalls and the site policy.
	consumer.ShortPick = newApplyPickShort(set, clock, processed, levels)
	group := cfg.taskCompletedConsumerGroup
	logger.Info("task-completed confirm-pick consumer configured",
		"task_types", "PICK,RELOCATE,REPLENISH", "count_booking", cfg.countBooking, "short_pick_trigger", cfg.exactShortfall, "short_pick_booking", true, "topic", inboundkafka.FulfillmentTopic, "dlq_topic", inboundkafka.FulfillmentTopic+".dlq",
		"consumer_group", group)

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		if err := consumer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			workerDied(ctx, logger, "task-completed confirm-pick consumer", err)
		}
	}()

	return transferConsumerHandle{
		stop: func() {},
		wait: func() { <-runDone },
		close: func() {
			if err := consumer.Close(); err != nil {
				logger.Error("error closing task-completed confirm-pick consumer", "error", err)
			}
		},
	}, nil
}

// newApplyPickShort wires the PickShortReported branch of the TaskCompleted
// consumer (ADR 0067, ADR 0068).
func newApplyPickShort(set adapterSet, clock ports.Clock, processed ports.ProcessedEventRepo, levels *usecases.BinLevelEmitter) *usecases.ApplyPickShort {
	return &usecases.ApplyPickShort{
		Tasks: set.countProgramme(clock), ProcessedEvents: processed, UnitOfWork: set.uow,
		Book: &usecases.BookShortPick{
			Stock: set.stock, Locations: set.locations, Reservations: set.reservations, Allocations: set.allocations,
			Events: set.publisher, Clock: clock, UnitOfWork: set.uow, Levels: levels, Containers: set.containers,
		},
	}
}

// newApplyCountTask wires the COUNT branch of the TaskCompleted consumer
// (ADR 0066): the same cycle count as POST /bins/{binId}/cycle-counts.
func newApplyCountTask(set adapterSet, clock ports.Clock, processed ports.ProcessedEventRepo) *usecases.ApplyCountTask {
	tasks := set.countProgramme(clock)
	return &usecases.ApplyCountTask{
		Count: &usecases.RunCycleCount{
			Stock: set.stock, Events: set.publisher, Clock: clock, UnitOfWork: set.uow, Levels: set.levelEmitter(clock),
			Containers: set.containers, Overages: set.overages, Allocations: set.allocations,
			ExactShortfall: set.exactShortfall, Tasks: tasks,
		},
		Tasks:           tasks,
		ProcessedEvents: processed,
		UnitOfWork:      set.uow,
	}
}

// newApplyRelocationTask wires the RELOCATE branch of the TaskCompleted
// consumer (ADR 0039): the same RelocateStock as POST /relocations, with the
// CloudEvents id claimed in processed_events in the move's UnitOfWork.
func newApplyRelocationTask(set adapterSet, clock ports.Clock, processed ports.ProcessedEventRepo, locationTypes ports.BinLocationTypeLookup) *usecases.ApplyRelocationTask {
	return &usecases.ApplyRelocationTask{
		Relocate:        newRelocateStock(set, clock, locationTypes),
		ProcessedEvents: processed,
		UnitOfWork:      set.uow,
	}
}

// newApplyReplenishTask wires the REPLENISH branch of the TaskCompleted
// consumer (ADR 0041): the same RelocateStock, with reason REPLENISHMENT, the
// CloudEvents id claimed under its own consumer name in the move's UnitOfWork.
func newApplyReplenishTask(set adapterSet, clock ports.Clock, processed ports.ProcessedEventRepo, locationTypes ports.BinLocationTypeLookup) *usecases.ApplyReplenishTask {
	return &usecases.ApplyReplenishTask{
		Relocate:        newRelocateStock(set, clock, locationTypes),
		ProcessedEvents: processed,
		UnitOfWork:      set.uow,
	}
}
