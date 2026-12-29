# Changelog

## monotelemetry-core-v0.0.3 (2026-12-30)

- Pass a closure returning `Body` to `Scope::emit`. Use JSON values in place of the borrowed `Fields`, `Value` and `ValueVisitor` APIs. `Event::name` accepts owned names through `Cow<'static, str>`.
- Use the `Sink` trait for flushing and shutdown. Wrappers can forward both operations through `drain`.
- Copy the incoming W3C trace ID only when both `trace_id` and `span_id` are absent.

## monotelemetry-macros-v0.0.3 (2026-12-30)

- Use a string literal for the `event!` name and serializable Rust expressions for field values. Replace nested object literals with a serializable struct or map. Pass `&value` to retain ownership of a `String`.

## monotelemetry-v0.0.3 (2026-12-30)

- Pass serializable values to `event!`. Use a string literal for the name and borrow owned strings that you need after the call. For direct emission, pass a closure returning `Body` to `Scope::emit`.
- Import `monotelemetry::Sink` when calling `flush` or `shutdown` directly on a database sink.

## monotelemetry-batch-v0.0.3 (2026-12-30)

- Use `Sink::flush` and `Sink::shutdown` to drain a batch. Clones share one worker and a single drain operation.

## monotelemetry-actix-v0.0.3 (2026-12-30)

- Use the 0.0.3 core for request scopes in Actix Web and awc.

## monotelemetry-poem-v0.0.3 (2026-12-30)

- Carry the local scope through Poem requests and response bodies with the 0.0.3 core.

## monotelemetry-reqwest-v0.0.3 (2026-12-30)

- Use the 0.0.3 core when injecting the active scope into outgoing requests.

## monotelemetry-tower-v0.0.3 (2026-12-30)

- Use the 0.0.3 core for server scope extraction and client header injection.

## monotelemetry-log-v0.0.3 (2026-12-30)

- Capture log messages and key-value fields in the 0.0.3 event body while retaining the original level and error information.

## monotelemetry-opentelemetry-v0.0.3 (2026-12-30)

- Replace `monotelemetry_opentelemetry::TraceIdSink` with `SpanContextSink`. Fill missing `context.trace_id` and `context.span_id` from the active span. If either ID conflicts, keep both fields unchanged.
- Span capture emits one `span` event on completion. Update queries that use `span.started` or `span.ended`. Its `time` is the start time and `body.duration_s` is elapsed time in seconds.
- Events recorded on a span keep their own names and timestamps. Read their attributes directly from `body`.

## monotelemetry-tracing-v0.0.3 (2026-12-30)

- Read one `span` event when the last handle closes. It carries the creation time, final fields and elapsed seconds in `body.duration_s`.

## monotelemetry-bigquery-v0.0.3 (2026-12-30)

- Import `monotelemetry::Sink` to call `flush` and `shutdown` directly on the sink.

## monotelemetry-clickhouse-v0.0.3 (2026-12-30)

- Partition the bundled table by month, order rows by time and index context values with a Bloom filter.
- Import `monotelemetry::Sink` to call `flush` and `shutdown` directly on the sink.

## monotelemetry-duckdb-v0.0.3 (2026-12-30)

- Import `monotelemetry::Sink` to call `flush` and `shutdown` directly on the sink.

## monotelemetry-postgres-v0.0.3 (2026-12-30)

- Add a BRIN index on time and a GIN index on context to the bundled schema.
- Import `monotelemetry::Sink` to call `flush` and `shutdown` directly on the sink.

## monotelemetry-scopedb-v0.0.3 (2026-12-30)

- Partition the bundled catalog by day, cluster by name and time, and index body, source and context for search.
- Import `monotelemetry::Sink` to call `flush` and `shutdown` directly on the sink.

## monotelemetry-snowflake-v0.0.3 (2026-12-30)

- Import `monotelemetry::Sink` to call `flush` and `shutdown` directly on the sink.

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
