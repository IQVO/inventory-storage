package main

import (
	"context"
	"errors"
	"log/slog"

	inboundkafka "github.com/claudioed/inventory-storage/internal/adapters/inbound/kafka"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/system"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/telemetry"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// buildInboundReceiptConsumer wires the inbound-receiving handover consumer
// (ADR 0037, inbound-receiving ADR 0003): it consumes ReceiptLineReceived on
// warehouse.inbound-receiving.events and books every Good line as a staged
// receipt through the existing ReceiveStock use case (the same effect as
// POST /stock-receipts), claiming each CloudEvents id in processed_events in
// the SAME transaction as the StockReceived outbox row. Damaged lines are
// booked as HELD stock (ADR 0052) in that same transaction: StockHeld through
// the outbox, never usable, waiting for a disposition.
//
// The consumer ALWAYS runs: Postgres and Kafka are the only runtime (the
// real-wiring ADR). loadConfig already refused a missing DATABASE_URL,
// KAFKA_BROKERS or INBOUND_RECEIPT_CONSUMER_GROUP (cfg.inboundReceiptConsumerGroup
// is INBOUND_RECEIPT_CONSUMER_GROUP), and StockReceived leaves the service
// through the always-on outbox relay.
//
// ctx is the shared inbound-consumer context (see run()), so shutdown's
// stopLookup cancel unblocks this loop too.
func buildInboundReceiptConsumer(
	ctx context.Context,
	logger *slog.Logger,
	cfg config,
	set adapterSet,
) (transferConsumerHandle, error) {
	metrics, err := telemetry.NewInboundReceiptMetrics()
	if err != nil {
		return noopTransferConsumer(), err
	}
	consumer := newInboundReceiptConsumer(logger, cfg, set, metrics)
	logger.Info("inbound-receiving receipt consumer configured",
		"topic", inboundkafka.InboundReceivingTopic, "consumer_group", cfg.inboundReceiptConsumerGroup)

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		if err := consumer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			workerDied(ctx, logger, "inbound-receiving receipt consumer", err)
		}
	}()

	return transferConsumerHandle{
		stop: func() {},
		wait: func() { <-runDone },
		close: func() {
			if err := consumer.Close(); err != nil {
				logger.Error("error closing inbound-receiving receipt consumer", "error", err)
			}
		},
	}, nil
}

// newInboundReceiptConsumer builds the consumer and its use cases (split out
// of buildInboundReceiptConsumer so the composition tests can inspect them).
func newInboundReceiptConsumer(logger *slog.Logger, cfg config, set adapterSet, metrics ports.InboundReceiptMetrics) *inboundkafka.InboundReceiptConsumer {
	processed := postgres.NewProcessedEventRepo(set.pool)
	linker := set.containerLinker(system.Clock{})
	book := &usecases.BookInboundReceiptLine{
		Receive: set.receiveStock(system.Clock{}),
		// A Damaged line is held, not dropped (ADR 0052): same claim, same
		// transaction, same outbox.
		Hold:            set.holdStock(system.Clock{}),
		ProcessedEvents: processed,
		UnitOfWork:      set.uow,
		Metrics:         metrics,
		HeldMetrics:     set.heldMetrics,
		// The line booking is the bound on containers (ADR 0045): it is stored
		// and the cartons waiting for it are settled in the same transaction.
		Bookings: set.bookings,
		Linker:   linker,
		// Which printed date the goods expire on (ADR 0069).
		ShelfLife: set.shelfLife,
	}
	consumer := inboundkafka.NewInboundReceiptConsumer(cfg.kafkaBrokers, cfg.inboundReceiptConsumerGroup, book, logger)
	// ReceiptCartonReceived rides the same consumer, group and topic: it
	// creates or links Containers and never books a quantity (ADR 0045).
	consumer.Carton = &usecases.LinkReceiptCarton{ProcessedEvents: processed, Pending: set.pendingLinks, Linker: linker, Held: set.held, UnitOfWork: set.uow}
	// ReceiptLineHeld rides the same consumer, group and topic: the held Good
	// units of a line become HELD stock, never usable (ADR 0058).
	// Only what is still staged is held; the rest is reported (ADR 0058).
	consumer.Hold = set.holdInboundReceiptLine(system.Clock{}, processed)
	return consumer
}
