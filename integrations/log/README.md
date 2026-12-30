# monotelemetry-log

Route records from libraries using `log` through the active MonoTelemetry emitter. Each record becomes a `log` event with a message, severity and any structured fields.

```sh
cargo add monotelemetry monotelemetry-log log
```

```rust
use monotelemetry::Scope;
use monotelemetry::sink::TerminalSink;
use monotelemetry_log::Translator;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    monotelemetry::init("uploads", TerminalSink::new())?;
    Translator::new().install()?;
    let _file = Scope::current().with("file_id", "F42").enter();
    log::info!("upload accepted");
    Ok(())
}
```

If the application already installs a logger, integrate the translator with that logger. A process can only install one global logger. Check for [overlapping capture paths](https://monotelemetry.io/docs/log-and-span-capture#avoiding-duplicate-delivery) before enabling another bridge.
