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

MonoTelemetry is an open event format. The Rust SDK records what happens in your application and carries shared IDs through related work. You can follow one file across services or compare uploads across projects using the same events.

[**Rust guide**](https://monotelemetry.io/docs/sdk/rust) · [**API reference**](https://docs.rs/monotelemetry) · [**Event specification**](https://monotelemetry.io/docs/specification)

## Record related events

Add the SDK to a Rust project and save the example as `src/main.rs`.

```sh
cargo add monotelemetry
```

```rust
use monotelemetry::{Context, Scope};
use monotelemetry::sink::TerminalSink;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    monotelemetry::init("uploads", TerminalSink::new())?;
    let file = Context::current()
        .with("project_id", "P7")
        .with("file_id", "F42");
    let _guard = Scope::bind(file);

    monotelemetry::event!("file.uploaded", size_bytes = 4096);
    monotelemetry::event!("file.indexed", pages = 3);
    Ok(())
}
```

Run `cargo run`. Both lines in the terminal should include `project_id="P7"` and `file_id="F42"`.

- **Body** describes one occurrence. Only the upload records `size_bytes` and only indexing records `pages`.
- **Source** describes where the event came from. The emitter supplies `service`. The terminal hides source fields by default.
- **Context** carries the IDs shared by both events. The guard keeps them active until it drops.

## Carry IDs into a task

A direct `.await` keeps the current scope. When spawning a Tokio task, capture the caller’s scope with `.in_current_scope()`. Use `.bind(file)` to replace only the IDs, `.bind(emitter)` to select an output, or `.in_scope(snapshot)` to run with all the captured bindings. Use `.bind(emitter.clone())` to keep using the same emitter elsewhere. Drop synchronous guards before awaiting.

Add Tokio and replace `src/main.rs` with this example.

```sh
cargo add tokio --features macros,rt
```

```rust
use monotelemetry::{Context, ScopedExt};
use monotelemetry::sink::TerminalSink;

async fn index() {
    monotelemetry::event!("file.indexed", pages = 3);
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    monotelemetry::init("uploads", TerminalSink::new())?;
    let file = Context::current()
        .with("project_id", "P7")
        .with("file_id", "F42");
    async {
        monotelemetry::event!("file.uploaded", size_bytes = 4096);
        tokio::spawn(index().in_current_scope()).await
    }
    .bind(file)
    .await?;
    Ok(())
}
```

Run `cargo run` again. Both events should carry the same project and file IDs, even though indexing runs in a separate task.

## Choose a destination

The sink passed to `init` determines where events go. `TerminalSink` writes a summary to standard error. Use `monotelemetry::sink::JsonSink::default()` for [JSON Lines](https://monotelemetry.io/docs/sdk/rust#json-lines) on standard output.

To store events, choose a [database sink](https://monotelemetry.io/docs/sdk/rust#database-sinks). To create a missing table at startup, set `.auto_create_table(true)` on its builder before `.build().await?`.

Keep a clone of each buffered sink. For a database sink, call `monotelemetry::init("uploads", sink.clone())?` and finish active tasks before calling `sink.shutdown().await`. Use `sink.flush().await` to wait for pending writes while continuing to record. A buffered `JsonSink` uses synchronous `sink.flush()`. Delivery failures are reported on standard error.

See [custom emitters and routing](https://monotelemetry.io/docs/sdk/rust#custom-emitters-and-routing) to select a different output for one event, filter by name or send events to multiple destinations.

## Integrations

Install middleware only on [trusted routes and clients](https://monotelemetry.io/docs/context-propagation#trust-boundaries). The adapters carry shared IDs in W3C Baggage and forward incoming Trace Context by default. Disable Trace Context with `.trace_context(false)` when another tracer handles it.

- **HTTP and gRPC** — [Propagation middleware](https://github.com/monotelemetry/propagation) for Tower, Axum, tonic, Actix Web, awc, Poem and Reqwest. Add [TraceIdSink](integrations/tracecontext) to include the incoming trace ID on one output.
- **Databases** — [BigQuery](integrations/bigquery/README.md), [ClickHouse](integrations/clickhouse/README.md), [DuckDB](integrations/duckdb/README.md), [PostgreSQL](integrations/postgres/README.md), [ScopeDB](integrations/scopedb/README.md), [Snowflake](integrations/snowflake/README.md).
- **Log and span capture** — [log](integrations/log/README.md), [tracing](integrations/tracing/README.md), [OpenTelemetry](integrations/opentelemetry/README.md).
- **Export** — [Use an existing OpenTelemetry provider](integrations/opentelemetry/README.md) or [set up an OTLP exporter](https://monotelemetry.io/docs/sdk/rust#otlp-over-http).

For custom integrations, see the [core types and sink interface](libs/core/README.md) and [batch writer](libs/batch/README.md).

## Run the examples

From a checkout of this repository, run an [example](examples/src) with Cargo.

```sh
cargo run -p examples --example basic_terminal
cargo run -p examples --example comment_notifications
cargo run -p examples --example async_context_and_baggage
cargo run -p examples --example sanitize_and_retain
cargo run -p examples --example log_to_event
cargo run -p examples --example tracing_to_event
cargo run -p examples --example otlp_collector
```

## Minimum Rust version policy

The workspace targets Rust Edition 2024 and supports Rust `1.91.0`. The PostgreSQL integration requires Rust `1.94.0`. Actix and the examples require Rust `1.95.0`.

The minimum supported Rust version may be increased in minor version updates (`0.y` while pre-1.0, or `1.y` after 1.0), and will not be raised in patch releases.

## License

This project is licensed under the [Apache License, Version 2.0](LICENSE).
