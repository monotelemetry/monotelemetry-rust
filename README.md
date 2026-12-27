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

Install the default emitter at startup. Run the example and look for `EVENT file.uploaded` and `size_bytes=4096` in the terminal.

```rust
use monotelemetry::Scope;
use monotelemetry::TerminalSink;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    monotelemetry::init("uploads", TerminalSink::new())?;
    let _request = Scope::current()
        .with("project_id", "P7")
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

### Carry IDs through a task

`Scope::current()` saves the active IDs, local emitter and incoming trace context. Use `.with(key, value)` to add or override an ID. For synchronous work, `.enter()` keeps the scope active until the guard drops. Drop the guard before `.await`.

Import `monotelemetry::ScopedExt` for async work. A direct `.await` keeps the current scope. Use `work().in_scope(file).await` to run with a saved scope. For a [new Tokio task](examples/src/comment_notifications.rs), capture the scope at the spawn site with `tokio::spawn(work().in_current_scope())`.

### Select an output

Use `indexer.scope()` to keep the current IDs and select a local emitter for a block or task. To send just one event through it, call `monotelemetry::event!(indexer, "file.indexed")`. Both leave the process default in place.

Chain `.sink(a).sink(b)` on the builder to send events to both destinations. Group sinks as `(a, b)` to share a filter or a transformation. Use `Vec<Box<dyn Sink>>` for a list assembled at runtime.

Use `MapSink::new(output, |mut event| { event.body.remove("password"); event })` to transform an owned event for one output. A filter inside the mapper sees the transformed event. Put a name filter outside it to skip the transformation.

If the name alone determines where an event goes, use `FilterSink::by_name`. When every destination rejects the name, `event!` skips the body expressions. Use `FilterSink::by_event` when a decision depends on the complete event.

For buffered database sinks, keep the emitter returned by `let app = monotelemetry::init("uploads", sink)?;`. Finish active tasks and call `app.shutdown().await` before closing the database connection. Shutdown waits for pending writes. Use `app.flush().await` only when you need to wait for writes and keep recording events.

### Export to OpenTelemetry

If your application already has an OpenTelemetry logger provider, use it at startup. The application owns the provider and shuts it down after the last event.

```rust
use monotelemetry_opentelemetry::OpenTelemetrySink;

let sink = OpenTelemetrySink::new(provider.clone());
monotelemetry::init("uploads", sink)?;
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

- Install `monotelemetry_log::Translator::new().install()?` after initializing the emitter to capture `log` records.
- Attach `monotelemetry_tracing::Translator::new().layer()` to a `tracing_subscriber` registry or call `Translator::new().install()?` to capture `tracing` spans and events.
- Enable MonoTelemetry middleware only on routes and clients that can share context. For example, use `monotelemetry_tower::propagate().server_layer()` for Axum or tonic and `monotelemetry_reqwest::propagate(reqwest::Client::builder()).build()?` for an HTTP client.
- The adapters propagate W3C Baggage and Trace Context. On outgoing requests, run OpenTelemetry first. The adapter preserves existing trace headers and adds missing Baggage keys. If the merged Baggage exceeds the limits or cannot be encoded, the adapter leaves the original Baggage headers untouched. Use `monotelemetry::TraceIdSink::new(output)` for the incoming trace ID or `monotelemetry_opentelemetry::TraceIdSink::new(output)` for the active span. Each fills a missing `context.trace_id` on that output only, so the outer wrapper gets the first opportunity.

## Workspace crates

| Crate                         | Path                         | Purpose                                                                         |
| :---------------------------- | :--------------------------- | :------------------------------------------------------------------------------ |
| `monotelemetry`               | `libs/monotelemetry`         | Initialization, built-in sinks, `event!` and public re-exports.                 |
| `monotelemetry-core`          | `libs/core`                  | Shared event types, `Emitter`, `Scope` and `Sink`.                              |
| `monotelemetry-opentelemetry` | `integrations/opentelemetry` | Log export (`OpenTelemetrySink`) and span capture (`SpanEvents`).               |
| `monotelemetry-bigquery`      | `integrations/bigquery`      | Batched BigQuery writes and table schema (`BigQuerySink`).                      |
| `monotelemetry-clickhouse`    | `integrations/clickhouse`    | Batched event sink and table schema for ClickHouse (`ClickHouseSink`).          |
| `monotelemetry-duckdb`        | `integrations/duckdb`        | Batched event sink and table schema for DuckDB (`DuckDBSink`).                  |
| `monotelemetry-postgres`      | `integrations/postgres`      | Batched PostgreSQL writes using SQLx (`PostgresSink`).                          |
| `monotelemetry-scopedb`       | `integrations/scopedb`       | Streaming event sink and table catalog for ScopeDB (`ScopeDBSink`).             |
| `monotelemetry-snowflake`     | `integrations/snowflake`     | Batched SQL API event sink and table schema for Snowflake (`SnowflakeSink`).    |
| `monotelemetry-actix`         | `integrations/actix`         | Actix Web middleware and optional awc client.                                   |
| `monotelemetry-poem`          | `integrations/poem`          | Poem endpoint middleware.                                                       |
| `monotelemetry-reqwest`       | `integrations/reqwest`       | Middleware for reqwest clients.                                                 |
| `monotelemetry-tower`         | `integrations/tower`         | Tower server and client layers for Axum and tonic.                              |
| `monotelemetry-log`           | `integrations/log`           | Bridge translating `log` records and `log::kv` pairs into MonoTelemetry events. |
| `monotelemetry-tracing`       | `integrations/tracing`       | `tracing_subscriber` layer translating spans and events into MonoTelemetry.     |
| `monotelemetry-batch`         | `libs/batch`                 | Shared background worker for database sinks.                                    |
| `monotelemetry-macros`        | `libs/macros`                | Procedural macro field parser backing `monotelemetry::event!`.                  |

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

The workspace targets Rust Edition 2024 and supports Rust `1.91.0`. The PostgreSQL integration requires Rust `1.94.0`. Actix and the examples require Rust `1.95.0`.

The minimum supported Rust version may be increased in minor version updates (`0.y` while pre-1.0, or `1.y` after 1.0), and will not be raised in patch releases.

## License

This project is licensed under the [Apache License, Version 2.0](LICENSE).
