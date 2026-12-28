# Changelog

## monotelemetry-core-v0.0.2 (2026-12-28)

- Skip invalid local Baggage keys during injection while preserving valid members and their properties.
- Suppress recursive telemetry while collecting pending writes from sinks.

## monotelemetry-macros-v0.0.2 (2026-12-28)

- Bind function parameters and expressions to context fields with `#[scope]` on synchronous and asynchronous functions.

## monotelemetry-v0.0.2 (2026-12-28)

- Use `#[monotelemetry::scope]` to bind fields for a function call and `JsonSink` to write one event per line.
- Terminal output prints the event name and original field keys. Call `.show_source(true)` to include source fields such as the caller location.

## monotelemetry-batch-v0.0.2 (2026-12-28)

- Use the 0.0.2 core sink interfaces and include examples of queue limits, flushing and shutdown.

## monotelemetry-actix-v0.0.2 (2026-12-28)

- Use the 0.0.2 core for request scopes and include propagation examples for Actix Web and awc.

## monotelemetry-poem-v0.0.2 (2026-12-28)

- Use the 0.0.2 core for request scopes and show how to install propagation middleware on a Poem endpoint.

## monotelemetry-reqwest-v0.0.2 (2026-12-28)

- Use the 0.0.2 core when injecting outgoing headers and include a client setup example.

## monotelemetry-tower-v0.0.2 (2026-12-28)

- Use the 0.0.2 core for propagation and include examples for client and server layers.

## monotelemetry-log-v0.0.2 (2026-12-28)

- Route log records to 0.0.2 emitters and include an example of installing the logger.

## monotelemetry-opentelemetry-v0.0.2 (2026-12-28)

- Use the 0.0.2 core for log export and span capture. Include examples of attaching trace IDs and managing the provider.

## monotelemetry-tracing-v0.0.2 (2026-12-28)

- Use the 0.0.2 core for event and span capture and show how to install the tracing layer.

## monotelemetry-bigquery-v0.0.2 (2026-12-28)

- Split streaming inserts by encoded request size. Skip an oversized row without dropping other rows in the batch.
- Support a local BigQuery emulator through the `emulator` feature and `MTEL_BIGQUERY_EMULATOR`.

## monotelemetry-clickhouse-v0.0.2 (2026-12-28)

- Use the 0.0.2 batch writer and include examples of configuring the ClickHouse table and queue limits.

## monotelemetry-duckdb-v0.0.2 (2026-12-28)

- Use the 0.0.2 batch writer and show how to send events to an in-memory DuckDB database.

## monotelemetry-postgres-v0.0.2 (2026-12-28)

- Use the 0.0.2 batch writer and show how to configure a PostgreSQL sink with a SQLx pool.

## monotelemetry-scopedb-v0.0.2 (2026-12-28)

- Use the 0.0.2 batch writer and include examples of configuring and draining the ScopeDB stream.

## monotelemetry-snowflake-v0.0.2 (2026-12-28)

- Use the 0.0.2 batch writer and include examples of configuring the Snowflake SQL API sink.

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
