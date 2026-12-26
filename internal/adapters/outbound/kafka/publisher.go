// Package kafka publishes cross-service integration events to the shared
// warehouse-systems Kafka broker. It implements ports.EventPublisher, so it
// drops in wherever the log or Postgres outbox publisher is used today.
//
// Only the reservation-lifecycle events (StockReserved, ReservationRevoked),
// the transfer replies, the receipt/stow facts (ADR 0030, ADR 0033), the
// relocation and bin-level feeds (ADR 0039, ADR 0040), the count-overage
// decisions (ADR 0057) and the promoted
// exception facts DiscrepancyDetected, ItemUnlocated and ItemStowed
// (ADR 0043, consumed by exception-management and returns-processing) are
// part of the published integration contract (see apis/asyncapi.yaml); the
// legacy ProductClassified (ADR 0031) was retired at product-master ADR 0003
// stage E (2026-10-17); every other
// domain event is a local concern and is not forwarded here.
package kafka

import (
	"context"
	"errors"

	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/inventory-storage/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// Topic is the integration events topic this service publishes to.
const Topic = "warehouse.inventory.events"

// reservationEntity is the `<entity>` segment of the CloudEvents `type` for
// the reservation-lifecycle and transfer-allocation-reply events (the
// Reservation aggregate raises StockReserved and ReservationRevoked, and
// AllocateTransferStock replies on its stock-holding path — see
// apis/asyncapi.yaml).
const reservationEntity = "reservation"

// stockEntity is the `<entity>` segment for the destination receipt/stow
// custody events (ADR 0033): TransferReceiptStaged and TransferStockStowed
// are facts about stock becoming (or preparing to become) usable at the
// destination site.
const stockEntity = "stock"

// tracerName scopes the publish spans this adapter emits.
const tracerName = "github.com/claudioed/inventory-storage/internal/adapters/outbound/kafka"

// spanName follows the fleet-wide convention for messaging spans:
// "kafka.publish <topic>" on the producer side, "kafka.consume <topic>" on
// the consumer side. This service only publishes.
const spanName = "kafka.publish " + Topic

// ErrReservationNotFound is returned when a ReservationRevoked event
// references a reservation the repo no longer has (should not happen: the
// use case saves the reservation before publishing).
var ErrReservationNotFound = errors.New("kafka publisher: reservation not found for revoked event")

// Writer is the subset of *kafkago.Writer the Publisher depends on, so unit
// tests can substitute a fake without a real broker.
type Writer interface {
	WriteMessages(ctx context.Context, msgs ...kafkago.Message) error
}

// Publisher publishes StockReserved and ReservationRevoked domain events as
// integration events on Topic. It satisfies both ports.EventPublisher
// (direct publish) and kafka.Encoder (used by postgres.OutboxPublisher to
// enqueue the wire-ready message inside a transaction — ADR 0017).
type Publisher struct {
	writer       Writer
	reservations ports.ReservationRepo
	// NewID mints the CloudEvents `id`. nil means a random UUID v4. The id
	// is minted ONCE in Encode and baked into the message value, so the
	// outbox row persists it and every relay redelivery carries the same id.
	NewID func() string
}

// NewPublisher builds a Publisher. reservations is used to look up the SKU,
// quantity, and demand reference for a ReservationRevoked event, since the
// domain event itself carries only the reservation id.
func NewPublisher(writer Writer, reservations ports.ReservationRepo) *Publisher {
	return &Publisher{writer: writer, reservations: reservations}
}

// NewWriter builds a *kafkago.Writer addressed at Topic on the given broker
// addresses. Balancer is kafkago.Hash (FNV-1a of the message Key), not
// LeastBytes: LeastBytes ignores Message.Key entirely when choosing a
// partition (it only uses len(Key) to track a byte counter), so it cannot
// route same-key messages to the same partition no matter what Key Encode
// sets — confirmed against a real broker (see
// TestPublisher_RealBroker_SameReservationLandsOnSamePartition). Hash is
// what actually makes the per-reservation ordering guarantee in Encode's
// doc comment true (ADR-0021).
func NewWriter(brokers ...string) *kafkago.Writer {
	//kafka:fixed-topic-writer cmd wires it only into NewPublisher (the direct integration Publisher), whose Publish writes Message{Key, Value, Headers} with no Topic; the package's Topic-setting Message (RelaySink.Send) goes through RelaySink.writer, which NewRelaySink builds with no Topic
	return &kafkago.Writer{
		BatchTimeout:           syncWriterBatchTimeout,
		RequiredAcks:           syncWriterRequiredAcks,
		Addr:                   kafkago.TCP(brokers...),
		Topic:                  Topic,
		Balancer:               &kafkago.Hash{},
		AllowAutoTopicCreation: true,
	}
}

// isIntegrationEvent reports whether event is one of the types this
// publisher forwards, without doing any repo lookup — a cheap pre-check
// so Publish never opens a producer span for an event it will not send.
func isIntegrationEvent(event shared.DomainEvent) bool {
	switch event.(type) {
	case shared.StockReserved, shared.ReservationRevoked,
		shared.TransferStockAllocated, shared.TransferStockAllocationRejected,
		shared.TransferStockAllocationReleased,
		shared.TransferReceiptStaged, shared.TransferStockStowed,
		shared.StockRelocated, shared.BinStockLevelChanged,
		shared.DiscrepancyDetected, shared.ItemUnlocated, shared.ItemStowed,
		shared.ContainerRegistered, shared.ContainerStowed, shared.CaseBroken, shared.ContainerEmptied,
		shared.ToteRegistered, shared.ToteFilled, shared.ToteStowed, // carry (Task 9 review)
		shared.StockHeld, shared.StockReleased, shared.StockDispositioned, shared.StagedHoldShortfall,
		shared.CountOverageReconciled, shared.CountOverageRejected,
		shared.CountTaskRaised, shared.CountTaskCompleted:
		return true
	default:
		return false
	}
}

// Encode maps event onto its integration wire form: a CloudEvents 1.0
// structured-mode event (ADR-0024) whose `data` is the event payload, the
// `content-type: application/cloudevents+json` header, and W3C trace headers injected from whatever span
// is active on ctx. The Kafka message Key is the aggregate id the event is
// about — for the reservation lifecycle the ReservationID, so StockReserved
// and ReservationRevoked for the SAME reservation land on the same partition
// and a consumer never observes them out of order (a real bug exposed when
// the shared broker's business topics grew from 1 to 8 partitions — see
// ADR-0021). The CloudEvents `subject` equals the key except for
// ItemUnlocated (key = SKU, subject = stock unit id — the analytics
// publisher's split, kept byte-identical by ADR 0043). It returns
// an empty slice (never an error) for an event outside this publisher's
// contract, so a caller — the outbox publisher included — can hand it the
// full event stream indiscriminately.
//
// The trace headers carry whatever span is active on ctx at the moment
// Encode runs: for a direct Publish call that is the "kafka.publish
// <topic>" producer span Publish itself opens before calling Encode; for
// the transactional-outbox path (postgres.OutboxPublisher) it is whatever
// span is wrapping the use case's Save+Publish call, since the eventual
// Kafka write happens later, asynchronously, via the relay.
func (p *Publisher) Encode(ctx context.Context, event shared.DomainEvent) ([]Encoded, error) {
	data, key, entity, err := encodeEvent(ctx, p, event)
	if err != nil {
		return nil, err
	}
	subject := key
	if data == nil {
		// Not one of the long-standing integration events: a promoted
		// exception fact (ADR 0043), or outside the contract altogether.
		data, key, subject, entity = encodePromotedEvent(event)
	}
	if data == nil {
		// Not part of this publisher's contract: no messages, no error.
		return nil, nil
	}

	msg, err := cloudevents.New(cloudevents.Spec{
		ID:        newEventID(p.NewID),
		Entity:    entity,
		EventName: event.EventName(),
		Subject:   subject,
		Time:      event.OccurredAt(),
		Stream:    cloudevents.StreamEvents,
		Version:   1,
		Data:      data,
	})
	if err != nil {
		return nil, err
	}

	// Inject whatever span is active on ctx: for a direct publish that is
	// the just-started publish span (see Publish below), so a downstream
	// consumer's Extract parents onto it.
	headers := []kafkago.Header{cloudevents.ContentTypeHeader()}
	otel.GetTextMapPropagator().Inject(ctx, headerCarrier{headers: &headers})

	return []Encoded{{Topic: Topic, EventType: cloudevents.Type(entity, event.EventName()), Key: []byte(key), Value: msg, Headers: headers}}, nil
}

// encodeReservationRevoked fills the ReservationRevoked payload from the
// reservation repo (the one event that needs a lookup): a missing
// reservation is ErrReservationNotFound, never a silent empty payload.
func encodeReservationRevoked(ctx context.Context, p *Publisher, e shared.ReservationRevoked) (any, string, string, error) {
	res, err := p.reservations.FindByID(ctx, e.ReservationID)
	if err != nil {
		return nil, "", "", err
	}
	if res == nil {
		return nil, "", "", ErrReservationNotFound
	}
	data := reservationData{SKU: res.SKU().String(), Quantity: res.Quantity().Int(), DemandRef: res.DemandRef()}
	return data, e.ReservationID, reservationEntity, nil
}

// encodeEvent maps one domain event onto its wire data payload, Kafka
// key, and CloudEvents entity segment. A nil data return (with nil
// error) means the event is not part of this publisher's contract — the
// caller returns no messages for it. ReservationRevoked is the one
// event that needs a repo lookup to fill its payload, so it takes the
// publisher and can fail with ErrReservationNotFound.
func encodeEvent(ctx context.Context, p *Publisher, event shared.DomainEvent) (data any, key, entity string, err error) {
	entity = reservationEntity

	switch e := event.(type) {
	case shared.StockReserved:
		data = reservationData{SKU: e.SKU.String(), Quantity: e.Quantity.Int(), DemandRef: e.DemandRef}
		key = e.ReservationID
	case shared.ReservationRevoked:
		return encodeReservationRevoked(ctx, p, e)
	case shared.TransferStockAllocated:
		legs := make([]transferAllocationLegOut, 0, len(e.Allocations))
		for _, leg := range e.Allocations {
			legs = append(legs, transferAllocationLegOut{StockUnitID: leg.StockUnitID, BinID: leg.BinID.String(), Quantity: leg.Quantity.Int()})
		}
		data = transferAllocatedData{
			TransferID:     e.TransferID,
			TransferLineID: e.TransferLineID,
			OriginSiteID:   e.OriginSiteID.String(),
			ReservationID:  e.ReservationID,
			SKU:            e.SKU.String(),
			Quantity:       e.Quantity.Int(),
			Allocations:    legs,
			ExpiresAt:      e.ExpiresAt.UTC(),
		}
		// Key = subject = reservation_id: the transfer saga's replies for
		// one reservation stay ordered on one partition (ADR-0021).
		key = e.ReservationID
	case shared.TransferStockAllocationRejected:
		data = transferRejectedData{
			TransferID:        e.TransferID,
			TransferLineID:    e.TransferLineID,
			OriginSiteID:      e.OriginSiteID.String(),
			SKU:               e.SKU.String(),
			RequestedQuantity: e.RequestedQuantity.Int(),
			Reason:            e.Reason,
		}
		// Key = subject = transfer_line_id: a rejection has no
		// reservation, so the line is the aggregate the reply is about.
		key = e.TransferLineID
	case shared.TransferStockAllocationReleased:
		data = transferReleasedData{
			TransferID:     e.TransferID,
			TransferLineID: e.TransferLineID,
			ReservationID:  e.ReservationID,
			OriginSiteID:   e.OriginSiteID.String(),
			SKU:            e.SKU.String(),
			Quantity:       e.Quantity.Int(),
			Outcome:        e.Outcome,
			Reason:         e.Reason,
		}
		// Key = subject = transfer_line_id, mirroring
		// TransferStockAllocationRejected: the release settles the line,
		// so the line is the aggregate the fact is about (ADR 0021).
		key = e.TransferLineID
	case shared.TransferReceiptStaged:
		data = receiptStagedData{
			TransferID:        e.TransferID,
			TransferLineID:    e.TransferLineID,
			DestinationSiteID: e.DestinationSiteID.String(),
			SKU:               e.SKU.String(),
			ExpectedQuantity:  e.ExpectedQuantity.Int(),
			ReceivedQuantity:  e.ReceivedQuantity.Int(),
			Variance:          e.Variance,
		}
		// Key = subject = transfer_line_id: the receipt (and every later
		// fact about this line, including its stow) stays ordered on one
		// partition (ADR 0021).
		key = e.TransferLineID
		entity = stockEntity
	case shared.TransferStockStowed:
		data = stockStowedData{
			TransferID:        e.TransferID,
			TransferLineID:    e.TransferLineID,
			DestinationSiteID: e.DestinationSiteID.String(),
			SKU:               e.SKU.String(),
			ReceivedQuantity:  e.ReceivedQuantity.Int(),
			StowedQuantity:    e.StowedQuantity.Int(),
			Allocations:       transferLegsOut(e.Allocations),
		}
		// Key = subject = transfer_line_id, same as the staged receipt:
		// stage-then-stow for one line lands in order on one partition.
		key = e.TransferLineID
		entity = stockEntity
	case shared.StockRelocated:
		data = newStockRelocatedData(e)
		// Key = subject = relocation_id: the Relocation is the aggregate
		// the fact is about (ADR 0021, ADR 0039).
		key = e.RelocationID
		entity = stockEntity
	default:
		return encodeLevelEvent(event)
	}
	return data, key, entity, nil
}

// encodeLevelEvent maps BinStockLevelChanged onto its wire data payload, Kafka
// key and entity segment (the only event of the per-bin level feed, split out
// of encodeEvent to keep that switch small). Key = subject = "<bin>:<sku>":
// every level of one (bin, sku) stays ordered on one partition, so a consumer
// that keeps the highest version sees them in order (ADR 0021, ADR 0040). Any
// other event is outside this publisher's contract (nil data, nil error).
func encodeLevelEvent(event shared.DomainEvent) (data any, key, entity string, err error) {
	e, ok := event.(shared.BinStockLevelChanged)
	if !ok {
		return encodeContainerEvent(event)
	}
	return newBinStockLevelChangedData(e), binLevelKey(e), stockEntity, nil
}

// Compile-time assertion that Publisher satisfies the outbox's Encoder port.
var _ Encoder = (*Publisher)(nil)

// Publish forwards event onto Kafka directly (no outbox). This is the
// EVENT_PUBLISHER=kafka path used when the service runs without Postgres;
// with a database configured the composition root wires the transactional
// outbox instead (postgres.OutboxPublisher, using Encode above), and
// outbox rows are drained onto Kafka by a separate RelaySink (ADR 0017) —
// this Publisher's own writer keeps its fixed Topic and is never reused
// as the relay's sink.
func (p *Publisher) Publish(ctx context.Context, event shared.DomainEvent) error {
	if !isIntegrationEvent(event) {
		return nil
	}

	ctx, span := otel.Tracer(tracerName).Start(ctx, spanName,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(Topic),
			semconv.MessagingOperationName("publish"),
		),
	)
	defer span.End()

	encoded, err := p.Encode(ctx, event)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	if len(encoded) == 0 {
		return nil
	}

	for _, enc := range encoded {
		span.SetAttributes(attribute.String("messaging.message.event_type", enc.EventType))
		// The writer carries this publisher's own fixed Topic (see
		// NewWriter), so the message itself must NOT set Topic — kafka-go
		// rejects a message with Topic set when the Writer also fixes one.
		msg := kafkago.Message{Key: enc.Key, Value: enc.Value, Headers: enc.Headers}
		if err := p.writer.WriteMessages(ctx, msg); err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return err
		}
	}
	return nil
}

// newEventID mints a CloudEvents `id` with gen, defaulting to a random
// UUID v4 when gen is nil.
func newEventID(gen func() string) string {
	if gen != nil {
		return gen()
	}
	return uuid.NewString()
}

// Close releases the underlying Kafka writer.
func (p *Publisher) Close() error {
	if w, ok := p.writer.(*kafkago.Writer); ok {
		return w.Close()
	}
	return nil
}
