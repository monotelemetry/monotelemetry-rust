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

If you export spans with `tracing-opentelemetry`, replace `.with(otel)` with `.with(monotelemetry_opentelemetry::tracing_layer(otel))`. This registers both layers and copies the closing span’s `trace_id` and `span_id` into the completion event for every sink. Registering the layers independently leaves the two pipelines unlinked.

Use `SpanContextSink` to copy active span IDs onto ordinary events and logs at a specific destination. Completed spans keep their own IDs even when another span is active.
