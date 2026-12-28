# monotelemetry-tracing

Capture `tracing` events and span boundaries using the active MonoTelemetry emitter.

```sh
cargo add monotelemetry monotelemetry-tracing tracing
```

```rust
use monotelemetry::{Scope, TerminalSink};
use monotelemetry_tracing::Translator;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    monotelemetry::init("uploads", TerminalSink::new())?;
    Translator::new().install()?;
    let _file = Scope::current().with("file_id", "F42").enter();
    tracing::info!(size_bytes = 4096, "upload accepted");
    Ok(())
}
```

For an existing `tracing_subscriber` registry, attach `Translator::new().layer()` to it. Installing a second global subscriber fails. Check for [overlapping capture paths](https://monotelemetry.io/docs/log-and-span-capture#duplicates) before enabling another bridge.
