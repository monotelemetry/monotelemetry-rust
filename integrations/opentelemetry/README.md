# monotelemetry-opentelemetry

Send MonoTelemetry events to an existing OpenTelemetry log pipeline. Keep the provider alive while events are being recorded. Its owner shuts it down after the last event.

```sh
cargo add monotelemetry monotelemetry-opentelemetry
```

```rust
use monotelemetry_opentelemetry::{OpenTelemetrySink, opentelemetry_sdk::logs::SdkLoggerProvider};

fn install(provider: &SdkLoggerProvider) -> Result<(), monotelemetry::emitter::SetGlobalEmitterError> {
    let output = OpenTelemetrySink::new(provider.clone());
    monotelemetry::init("uploads", output)?;
    Ok(())
}
```

Call `install(&provider)?` once at startup. For a new pipeline, follow the [OTLP exporter setup](https://monotelemetry.io/docs/sdk/rust#export-logs).

If you export spans with `tracing-opentelemetry`, pass your existing layer to `monotelemetry_opentelemetry::tracing_layer(otel)` and register the pair once. This lets `OpenTelemetrySink` and `SpanContextSink` read each closing span’s own IDs. The integration includes MonoTelemetry’s tracing adapter automatically.
