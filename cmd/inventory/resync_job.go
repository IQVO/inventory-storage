package main

import (
	"context"
	"log/slog"
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/telemetry"
)

// resyncServiceName is the job's OTEL_SERVICE_NAME default.
const resyncServiceName = "inventory-storage-resync"

// runResyncJob runs the resync subcommand with the same telemetry as the
// service: traces and metrics flushed before it exits, under one span.
func runResyncJob(ctx context.Context, args []string) (err error) {
	get := func(key, fallback string) string {
		if v := os.Getenv(key); v != "" {
			return v
		}
		return fallback
	}
	logger := newLogger(os.Getenv("LOG_LEVEL"))
	slog.SetDefault(logger)

	flush, err := startTelemetry(logger, config{
		serviceName:    get("OTEL_SERVICE_NAME", resyncServiceName),
		serviceVersion: get("SERVICE_VERSION", telemetry.DefaultServiceVersion),
		otlpEndpoint:   get("OTEL_EXPORTER_OTLP_ENDPOINT", telemetry.DefaultEndpoint),
	})
	if err != nil {
		return err
	}
	defer flush()

	ctx, span := otel.Tracer("github.com/claudioed/inventory-storage/cmd/inventory").Start(ctx, resyncCommand)
	defer func() {
		if err != nil {
			span.SetStatus(codes.Error, "resync failed")
		}
		span.End()
	}()
	return runResyncCommand(ctx, args, os.Getenv, logger)
}
