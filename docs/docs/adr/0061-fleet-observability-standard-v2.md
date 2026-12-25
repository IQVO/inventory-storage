---
id: 0061-fleet-observability-standard-v2
slug: /adr/0061
title: "0061. Fleet observability standard v2"
sidebar_label: "0061. Observability standard v2"
sidebar_position: 61
description: "ADR 0061: one HTTP chain with probes excluded, trace ids in logs, client spans on outbound HTTP, pool stats on every pgxpool, a consumer span for every Kafka message, a producer span for every published one, one span per MCP tool call, and consumer errors that never quote the payload."
---

# 0061. Fleet observability standard v2

## Status

Accepted (2026-12-25). Extends [ADR 0016](/docs/adr/0016-standard-metrics-convention).

## Context

The service already exported traces and metrics, but the signals had holes: the
MCP and A2A servers had no request log or panic recovery, `/readyz` was traced,
only the analytics consumer opened a consumer span, the outbox relay and the
dead-letter writers opened no producer span, the OLTP pool had no pool metrics,
and outbound HTTP calls broke the trace. The CloudEvents SDK's `DataAs` error
prints the whole event payload, so it reached logs, spans and `x-dlq-error`.

## Decision

- REST, reports, MCP and A2A share `httpobs.UseObservability`: RequestID, span,
  RED metrics, request log, recovery. `/healthz` and `/readyz` are excluded.
- Outbound HTTP uses `otelhttp.NewTransport`; every pgxpool records pool stats.
- Every consumed message is handled in a `kafka.consume <topic>` span parented
  on the producer. The facility cache's boot replay opens none, except for a
  failure. A message committed past marks its span as failed.
- Every message the relay or a dead-letter writer sends has its own
  `kafka.publish <topic>` span.
- MCP opens one span per `tools/call`; the tool name is bounded and no error
  text is recorded.
- Consumers decode with `safeerr.Decode` and `safeerr.DataAs`, whose errors name
  the kind, field and offset only. A fitness test bans `e.DataAs`.

## Consequences

`x-dlq-error` no longer carries the undecodable value: read it from the dead
letter's body, which is unchanged. No API, event, schema or migration changes.
