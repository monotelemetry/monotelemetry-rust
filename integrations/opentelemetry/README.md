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

Call `install(&provider)?` once at startup. For a new pipeline, follow the [OTLP exporter setup](https://monotelemetry.io/docs/sdk/rust#otlp-over-http).

If you export spans with `tracing-opentelemetry`, use `.with(monotelemetry_opentelemetry::tracing_layer(otel))` to register both layers. This lets `OpenTelemetrySink` and `SpanContextSink` read each closing span’s own IDs.

If you register the layers separately, call `.with(monotelemetry_tracing::layer()).with(otel)` in that order. Registering `otel` first removes the span context before MonoTelemetry can read it, so completed span events receive no automatic IDs.
