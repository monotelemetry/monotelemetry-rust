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

Every record follows a five-part event envelope (`time`, `name`, `source`, `context`, and `body`). Emitters are ordinary values that can be passed explicitly to subsystems and tests or installed as a process default, while scopes attach immutable key-value context across synchronous call stacks, async futures, streams, and service boundaries.

## Getting started

### Emit structured events

Add `monotelemetry` to `Cargo.toml`:

```shell
cargo add monotelemetry
```

Build an `Emitter`, bind request context on a `Scope`, and emit structured fields with `monotelemetry::event!`:

```rust
use monotelemetry::Emitter;
use monotelemetry::JsonSink;

fn main() {
    let app = Emitter::builder()
        .source("service", "uploads")
        .sink(JsonSink::stdout())
        .build();

    let request = app
        .scope()
        .with("workspace_id", "W7")
        .with("file_id", "F42");

    request.run(|| {
        monotelemetry::event!(
            "file.uploaded",
            size_bytes = 4096,
            content_type = "application/pdf",
        );
    });
}
```

Use `TerminalSink::new()` for human-readable terminal lines during local development, `MemorySink::new()` for assertions in tests, and `Sink` combinators (`filter_name`, `filter`, `sample`) to route or sample events per destination.

### Export to OpenTelemetry

Add `monotelemetry-otel` with the `otlp` feature to batch and export events as OpenTelemetry log records over OTLP/HTTP:

```shell
cargo add monotelemetry monotelemetry-otel --features monotelemetry-otel/otlp
```

```rust
use monotelemetry::Emitter;
use monotelemetry_otel::OtelSink;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let builder = Emitter::builder().source("service", "uploads");
    let sink = OtelSink::http(builder.source_fields(), "http://localhost:4318/v1/logs")?;
    let app = builder.sink(sink.clone()).build();

    app.scope().with("file_id", "F42").run(|| {
        monotelemetry::event!("file.uploaded", size_bytes = 4096);
    });

    sink.shutdown()?;
    Ok(())
}
```

### Bridge `log`, `tracing`, and W3C propagation

Install ecosystem adapters so dependency logs and cross-service requests share the active `Scope`:

- **Capture `log` records**: install `monotelemetry_log::Translator::new().install()?` after `app.install()?`.
- **Capture `tracing` spans and events**: attach `monotelemetry_tracing::Translator::new().layer()` to a `tracing_subscriber` registry or call `Translator::new().install()?`.
- **Propagate context across async tasks and HTTP/gRPC**: import `monotelemetry::InScope` to bind futures and streams with `.in_scope()` or `.with_scope(scope)`, and configure `monotelemetry_w3c::Propagator` layers for `tower` (`axum`, `tonic`) or `actix-web`.

## Workspace crates

| Crate                      | Path                      | Purpose                                                                           |
| :------------------------- | :------------------------ | :-------------------------------------------------------------------------------- |
| `monotelemetry`            | `libs/core`               | Core event model, `Emitter`, `Scope`, `Value`, `Sink`, built-in sinks, `event!`.  |
| `monotelemetry-otel`       | `integrations/otel`       | OTLP log exporter (`OtelSink`) and OpenTelemetry span processor (`SpanEvents`).   |
| `monotelemetry-clickhouse` | `integrations/clickhouse` | Batched event sink and table schema for ClickHouse (`ClickHouseSink`).            |
| `monotelemetry-duckdb`     | `integrations/duckdb`     | Batched event sink and table schema for DuckDB (`DuckDBSink`).                    |
| `monotelemetry-scopedb`    | `integrations/scopedb`    | Streaming event sink and table catalog for ScopeDB (`ScopeDBSink`).               |
| `monotelemetry-snowflake`  | `integrations/snowflake`  | Batched SQL API event sink and table schema for Snowflake (`SnowflakeSink`).      |
| `monotelemetry-log`        | `integrations/log`        | Bridge translating `log` records and `log::kv` pairs into MonoTelemetry events.   |
| `monotelemetry-tracing`    | `integrations/tracing`    | `tracing_subscriber` layer translating spans and events into MonoTelemetry.       |
| `monotelemetry-w3c`        | `integrations/w3c`        | W3C Baggage and Trace Context propagation with `tower` and `actix` middleware.    |
| `monotelemetry-snapshot`   | `integrations/snapshot`   | Periodic component snapshot scheduler and atomic counters/gauges.                 |
| `monotelemetry-baggage`    | `libs/baggage`            | Zero-dependency immutable W3C Baggage map and HTTP header codec.                  |
| `monotelemetry-batch`      | `libs/batch`              | Shared background batch delivery worker and OpenTelemetry trace context helper.   |
| `monotelemetry-macros`     | `libs/macros`             | Procedural macro field parser backing `monotelemetry::event!`.                    |

## Examples

Runnable end-to-end scenarios live in the [`examples`](examples) crate:

```shell
cargo run -p examples --example basic_terminal
cargo run -p examples --example async_context_and_baggage
cargo run -p examples --example log_to_event
cargo run -p examples --example tracing_to_event
cargo run -p examples --example periodic_snapshot
```

Full documentation and language guides are available at [monotelemetry.io](https://monotelemetry.io).

## Minimum Rust version policy

This workspace targets Rust Edition 2024, and its minimum supported `rustc` version (MSRV) is `1.91.0`.

The minimum supported Rust version may be increased in minor version updates (`0.y` while pre-1.0, or `1.y` after 1.0), and will not be raised in patch releases.

## License

This project is licensed under the [Apache License, Version 2.0](LICENSE).
