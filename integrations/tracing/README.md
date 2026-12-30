# monotelemetry-tracing

Capture `tracing` events and completed spans using the active MonoTelemetry emitter. When a span closes, its `span` event carries the creation time, final fields and elapsed seconds in `body.duration_s`.

```sh
cargo add monotelemetry monotelemetry-tracing tracing
```

```rust
use monotelemetry::Scope;
use monotelemetry::sink::TerminalSink;
use monotelemetry_tracing::Translator;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    monotelemetry::init("uploads", TerminalSink::new())?;
    Translator::new().install()?;
    let _file = Scope::current().with("file_id", "F42").enter();
    tracing::info!(size_bytes = 4096, "upload accepted");
    Ok(())
}
```

For an existing `tracing_subscriber` registry, attach `Translator::new().layer()` to it. Installing a second global subscriber fails.

If you export spans with `tracing-opentelemetry`, call `.with(Translator::new().layer()).with(otel)` in that order. You can also use `.with(monotelemetry_opentelemetry::tracing_layer(otel))` to register both layers in that order.

Check for [overlapping capture paths](https://monotelemetry.io/docs/log-and-span-capture#avoiding-duplicate-delivery) before enabling another bridge.
