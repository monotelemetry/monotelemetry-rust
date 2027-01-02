# monotelemetry-tracing

Capture `tracing` events and completed spans. When the last handle closes, the `span` event uses the current emitter and MonoTelemetry context. It records the closing timestamp, final fields and elapsed seconds in `body.duration_s`. Entering a span leaves the current MonoTelemetry scope unchanged.

Use a `tracing` filter to control which spans the layer records. MonoTelemetry filters the `span` event only when the last handle closes.

```sh
cargo add monotelemetry monotelemetry-tracing tracing
```

```rust
use monotelemetry::{Context, Scope};
use monotelemetry::sink::TerminalSink;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    monotelemetry::init("uploads", TerminalSink::new())?;
    monotelemetry_tracing::install()?;
    let _file = Scope::bind(Context::current().with("file_id", "F42"));
    tracing::info!(size_bytes = 4096, "upload accepted");
    Ok(())
}
```

For an existing `tracing_subscriber` registry, attach `monotelemetry_tracing::layer()` to it. Installing a second global subscriber fails.

The plain layer captures spans without adding trace or span IDs. If you already export spans with `tracing-opentelemetry`, replace `.with(otel)` with `.with(monotelemetry_opentelemetry::tracing_layer(otel))` to include each closing span’s OpenTelemetry IDs. The combination includes the translator.

Check for [overlapping capture paths](https://monotelemetry.io/docs/log-and-span-capture#avoiding-duplicate-delivery) before enabling another bridge.
