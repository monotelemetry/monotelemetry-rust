# monotelemetry-tracecontext

Wrap a sink with `TraceIdSink::new(sink)` to include the incoming W3C trace ID when an event carries neither a trace ID nor a span ID. Accept headers with [propagation middleware](https://github.com/monotelemetry/propagation) on trusted routes. For active OpenTelemetry spans, use `monotelemetry_opentelemetry::SpanContextSink` instead.
