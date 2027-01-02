# monotelemetry-tracecontext

Wrap a sink with `TraceIdSink::new(sink)` to include the incoming W3C trace ID when an ordinary event carries neither a trace ID nor a span ID. Span summaries keep their own IDs. Accept headers with [propagation middleware](https://github.com/monotelemetry/propagation) on trusted routes. For active OpenTelemetry spans, use `monotelemetry_opentelemetry::SpanContextSink` instead.
