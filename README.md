# MonoTelemetry

[![Crates.io][crates-badge]][crates-url]
[![Documentation][docs-badge]][docs-url]
[![MSRV 1.91][msrv-badge]](https://www.whatrustisit.com)
[![Apache 2.0 licensed][license-badge]][license-url]
[![Build Status][actions-badge]][actions-url]

[crates-badge]: https://img.shields.io/crates/v/monotelemetry.svg
[crates-url]: https://crates.io/crates/monotelemetry
[docs-badge]: https://docs.rs/monotelemetry/badge.svg
[docs-url]: https://docs.rs/monotelemetry
[msrv-badge]: https://img.shields.io/badge/MSRV-1.91-green?logo=rust
[license-badge]: https://img.shields.io/badge/license-Apache--2.0-blue
[license-url]: LICENSE
[actions-badge]: https://github.com/monotelemetry/monotelemetry-rust/actions/workflows/ci.yml/badge.svg
[actions-url]: https://github.com/monotelemetry/monotelemetry-rust/actions/workflows/ci.yml

MonoTelemetry is a structured telemetry library for Rust built around wide events, scoped context propagation, and pluggable delivery sinks.

Every event carries `time`, `name`, `source`, `context` and `body`. Source and body fields can hold JSON values. Context fields carry string values across scopes and service boundaries. Install a default emitter once at startup or pass a local emitter to a subsystem or test.

## Getting started

### Emit structured events

Add `monotelemetry` to `Cargo.toml`:

```shell
cargo add monotelemetry
```

Install the default emitter at startup and bind the request IDs for the duration of a synchronous call.

```rust
use monotelemetry::Emitter;
use monotelemetry::JsonSink;
use monotelemetry::Scope;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let app = Emitter::builder()
        .source("service", "uploads")
        .sink(JsonSink::stdout())
        .build();

    app.install()?;
    let _request = Scope::current()
        .with("workspace_id", "W7")
        .with("file_id", "F42")
        .enter();

    monotelemetry::event!(
        "file.uploaded",
        size_bytes = 4096,
        content_type = "application/pdf",
    );
    Ok(())
}
```

Use `TerminalSink::new()` for human-readable terminal output and `MemorySink::new()` for tests. Wrap a sink in `NameFilterSink` to check the event name before evaluating the body, or in `FilterSink` to inspect the complete event. `MultiSink` sends an event to each matching output.

### Export to OpenTelemetry

If your application already has an OpenTelemetry logger provider, use it at startup. The application owns the provider and shuts it down after the last event.

```rust
use monotelemetry::Emitter;
use monotelemetry_opentelemetry::OpenTelemetrySink;

let app = Emitter::builder()
    .source("service", "uploads")
    .sink(OpenTelemetrySink::new(provider.clone()))
    .build();
app.install()?;
```

### Set up an OTLP exporter

For a standalone application, create a provider with the official HTTP exporter. Passing the same resource to the sink keeps matching source fields off individual log records.

```shell
cargo add monotelemetry monotelemetry-opentelemetry
cargo add opentelemetry-otlp@0.33 --no-default-features --features logs,http-proto,reqwest-blocking-client,reqwest-rustls
```

```rust
use monotelemetry::{Emitter, Scope};
use monotelemetry_opentelemetry::{
    OpenTelemetrySink,
    opentelemetry_sdk::logs::SdkLoggerProvider,
    resource,
};
use opentelemetry_otlp::LogExporter;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let builder = Emitter::builder()
        .source("service", "checkout")
        .source("service_version", "2.4.1");
    let resource = resource(builder.source_fields());
    let exporter = LogExporter::builder().with_http().build()?;
    let provider = SdkLoggerProvider::builder()
        .with_resource(resource.clone())
        .with_batch_exporter(exporter)
        .build();
    let sink = OpenTelemetrySink::new(provider.clone()).with_resource(resource);
    let app = builder.sink(sink).build();

    app.install()?;
    let scope = Scope::current()
        .with("tenant_id", "acme")
        .with("order_id", "ord_42");
    {
        let _guard = scope.enter();
        monotelemetry::event!(
            "order.created",
            items = 3,
            total_cents = 4900,
        );
    }
    provider.shutdown()?;
    Ok(())
}
```

### Bridge logs and propagate context

- Install `monotelemetry_log::Translator::new().install()?` after `app.install()?` to capture `log` records.
- Attach `monotelemetry_tracing::Translator::new().layer()` to a `tracing_subscriber` registry or call `Translator::new().install()?` to capture `tracing` spans and events.
- Use `emitter.bind()` or `context.bind()` to replace just that value. Use `scope.enter()` to restore a complete snapshot. Keep the guard alive for the synchronous work and drop it before `.await`.
- Import `monotelemetry::ScopedExt` for futures, streams and thread closures. Call `task.in_current_scope()` to capture the current scope immediately or `task.in_scope(scope)` to use a saved snapshot.
- Use `monotelemetry_propagation::Propagator` on internal routes and clients that can share all eligible context fields. Its middleware forwards W3C Baggage and Trace Context separately. Use `.trace_context(false)` when OpenTelemetry handles tracing. Wrap an output in `TraceIdSink` to include `trace_id` in that output.

## Workspace crates

| Crate                         | Path                         | Purpose                                                                                 |
| :---------------------------- | :--------------------------- | :-------------------------------------------------------------------------------------- |
| `monotelemetry`               | `libs/core`                  | Core event model, `Emitter`, `Scope`, `Value`, `Sink`, built-in sinks, `event!`.        |
| `monotelemetry-opentelemetry` | `integrations/opentelemetry` | Log export (`OpenTelemetrySink`) and span capture (`SpanEvents`).                       |
| `monotelemetry-bigquery`      | `integrations/bigquery`      | Batched BigQuery writes and table schema (`BigQuerySink`).                              |
| `monotelemetry-clickhouse`    | `integrations/clickhouse`    | Batched event sink and table schema for ClickHouse (`ClickHouseSink`).                  |
| `monotelemetry-duckdb`        | `integrations/duckdb`        | Batched event sink and table schema for DuckDB (`DuckDBSink`).                          |
| `monotelemetry-postgres`      | `integrations/postgres`      | Batched PostgreSQL writes using SQLx (`PostgresSink`).                                  |
| `monotelemetry-scopedb`       | `integrations/scopedb`       | Streaming event sink and table catalog for ScopeDB (`ScopeDBSink`).                     |
| `monotelemetry-snowflake`     | `integrations/snowflake`     | Batched SQL API event sink and table schema for Snowflake (`SnowflakeSink`).            |
| `monotelemetry-log`           | `integrations/log`           | Bridge translating `log` records and `log::kv` pairs into MonoTelemetry events.         |
| `monotelemetry-tracing`       | `integrations/tracing`       | `tracing_subscriber` layer translating spans and events into MonoTelemetry.             |
| `monotelemetry-propagation`   | `integrations/propagation`   | W3C propagation for Tower, Actix, Poem and reqwest. Includes `TraceIdSink`.             |
| `monotelemetry-batch`         | `libs/batch`                 | Shared background worker for database sinks.                                            |
| `monotelemetry-macros`        | `libs/macros`                | Procedural macro field parser backing `monotelemetry::event!`.                          |

## Examples

Runnable end-to-end scenarios live in the [`examples`](examples) crate:

```shell
cargo run -p examples --example basic_terminal
cargo run -p examples --example async_context_and_baggage
cargo run -p examples --example log_to_event
cargo run -p examples --example tracing_to_event
cargo run -p examples --example otlp_collector
```

Full documentation and language guides are available at [monotelemetry.io](https://monotelemetry.io).

## Minimum Rust version policy

The workspace targets Rust Edition 2024 and supports Rust `1.91.0`. The PostgreSQL integration requires Rust `1.94.0`.

The minimum supported Rust version may be increased in minor version updates (`0.y` while pre-1.0, or `1.y` after 1.0), and will not be raised in patch releases.

## License

This project is licensed under the [Apache License, Version 2.0](LICENSE).
