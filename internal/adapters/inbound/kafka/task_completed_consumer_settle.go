package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/inventory-storage/internal/adapters/kafka/consumespan"
	"github.com/claudioed/inventory-storage/internal/adapters/kafka/producespan"
	"github.com/claudioed/inventory-storage/internal/adapters/kafka/safeerr"
)

// settle drives one message to a final state: handled/ignored, or
// dead-lettered. It returns an error only when ctx ends first (the offset is
// then NOT committed and the message is redelivered).
func (c *TaskCompletedConsumer) settle(ctx context.Context, msg kafkago.Message) error {
	backoff := c.Backoff
	if backoff == nil {
		backoff = retryBackoff
	}
	maxAttempts := c.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxHandleAttempts
	}

	for attempt := 1; ; attempt++ {
		// spanCtx ties the retry and dead-letter lines, and the dead-letter
		// message, to the failed attempt's trace.
		spanCtx, err := consumespan.Process(ctx, consumerTracerName, msg, true, func(ctx context.Context) error {
			return c.Handle(ctx, msg)
		})
		if err == nil {
			return nil
		}
		if errors.Is(err, errPoison) {
			c.Logger.ErrorContext(spanCtx, "task-completed message is malformed; dead-lettering",
				"error", sanitizeErr(err), "partition", msg.Partition, "offset", msg.Offset)
			return c.deadLetter(spanCtx, msg, err)
		}
		if ctx.Err() != nil {
			return ctx.Err() // shutting down: never dead-letter a message only cancellation interrupted
		}
		if attempt >= maxAttempts {
			c.Logger.ErrorContext(spanCtx, "task-completed handling kept failing; dead-lettering after bounded retries",
				"error", sanitizeErr(err), "attempts", attempt, "partition", msg.Partition, "offset", msg.Offset)
			return c.deadLetter(spanCtx, msg, fmt.Errorf("gave up after %d attempts: %w", attempt, err))
		}
		c.Logger.WarnContext(spanCtx, "task-completed handling failed; retrying same message",
			"error", sanitizeErr(err), "attempt", attempt, "partition", msg.Partition, "offset", msg.Offset)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff(attempt)):
		}
	}
}

// deadLetter stores msg (raw value and key, plus x-dlq-* headers) on the DLQ
// topic. It retries the DLQ write until it succeeds or ctx ends: committing
// past a message whose dead-letter write failed would lose it.
func (c *TaskCompletedConsumer) deadLetter(ctx context.Context, msg kafkago.Message, cause error) error {
	backoff := c.Backoff
	if backoff == nil {
		backoff = retryBackoff
	}
	headers := append([]kafkago.Header{}, msg.Headers...)
	headers = append(headers,
		kafkago.Header{Key: "x-dlq-source-topic", Value: []byte(c.Topic)},
		kafkago.Header{Key: "x-dlq-error", Value: []byte(safeerr.Text(cause))},
		kafkago.Header{Key: "x-dlq-failed-at", Value: []byte(time.Now().UTC().Format(time.RFC3339))},
	)
	out := kafkago.Message{Key: msg.Key, Value: msg.Value, Headers: headers}
	for attempt := 1; ; attempt++ {
		traced, end := producespan.Start(ctx, c.Topic+dlqSuffix, out)
		err := c.DeadLetter.WriteMessages(ctx, traced)
		end(err)
		if err == nil {
			return nil
		}
		c.Logger.ErrorContext(ctx, "task-completed dead-letter write failed; retrying",
			"error", sanitizeErr(err), "attempt", attempt, "partition", msg.Partition, "offset", msg.Offset)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff(attempt)):
		}
	}
}
