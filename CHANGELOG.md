# Changelog

## monotelemetry-core-v0.0.1 (2026-12-27)

- Define events, scopes, emitters and the sink interface shared by SDK integrations.

## monotelemetry-macros-v0.0.1 (2026-12-27)

- Parse the fields passed to `monotelemetry::event!`.

## monotelemetry-v0.0.1 (2026-12-27)

- Record structured events with `event!`, carry context across tasks and route events to one or more sinks.

## monotelemetry-batch-v0.0.1 (2026-12-27)

- Buffer database writes in bounded queues and drain pending batches on shutdown.

## monotelemetry-actix-v0.0.1 (2026-12-27)

- Propagate W3C Baggage and Trace Context through Actix Web and awc.

## monotelemetry-poem-v0.0.1 (2026-12-27)

- Extract W3C Baggage and Trace Context on incoming Poem requests.

## monotelemetry-reqwest-v0.0.1 (2026-12-27)

- Inject W3C Baggage and Trace Context into outgoing reqwest requests.

## monotelemetry-tower-v0.0.1 (2026-12-27)

- Propagate W3C Baggage and Trace Context through Tower services and clients.

## monotelemetry-log-v0.0.1 (2026-12-27)

- Capture `log` records as MonoTelemetry events.

## monotelemetry-opentelemetry-v0.0.1 (2026-12-27)

- Capture OpenTelemetry spans and export MonoTelemetry events as OpenTelemetry log records.

## monotelemetry-tracing-v0.0.1 (2026-12-27)

- Capture `tracing` events in the active MonoTelemetry scope.

## monotelemetry-bigquery-v0.0.1 (2026-12-27)

- Write event batches to BigQuery.

## monotelemetry-clickhouse-v0.0.1 (2026-12-27)

- Write event batches to ClickHouse.

## monotelemetry-duckdb-v0.0.1 (2026-12-27)

- Write event batches to DuckDB.

## monotelemetry-postgres-v0.0.1 (2026-12-27)

- Write event batches to PostgreSQL using a SQLx connection pool.

## monotelemetry-scopedb-v0.0.1 (2026-12-27)

- Write event batches to ScopeDB.

## monotelemetry-snowflake-v0.0.1 (2026-12-27)

- Write event batches to Snowflake.
