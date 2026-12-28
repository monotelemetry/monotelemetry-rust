# monotelemetry-opentelemetry

Send MonoTelemetry events to an existing OpenTelemetry log pipeline. Keep the provider alive while events are being recorded. Its owner shuts it down after the last event.

```sh
cargo add monotelemetry monotelemetry-opentelemetry
```

```rust
use monotelemetry_opentelemetry::{OpenTelemetrySink, opentelemetry_sdk::logs::SdkLoggerProvider};

fn install(provider: &SdkLoggerProvider) -> Result<(), monotelemetry::SetGlobalEmitterError> {
    let output = OpenTelemetrySink::new(provider.clone());
    monotelemetry::init("uploads", output)?;
    Ok(())
}
```

Call `install(&provider)?` once at startup. For a new pipeline, follow the [OTLP exporter setup](https://monotelemetry.io/docs/sdk/rust#export-logs). Enable the `trace` feature to [capture OpenTelemetry spans](https://monotelemetry.io/docs/sdk/rust#span-events) as events.
