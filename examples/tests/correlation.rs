// Copyright 2026 MonoTelemetry Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::event;
use monotelemetry_opentelemetry::OpenTelemetrySink;
use monotelemetry_opentelemetry::SpanContextSink;
use monotelemetry_opentelemetry::SpanEvents;
use monotelemetry_opentelemetry::opentelemetry::Context;
use monotelemetry_opentelemetry::opentelemetry::trace::Span as _;
use monotelemetry_opentelemetry::opentelemetry::trace::TraceContextExt as _;
use monotelemetry_opentelemetry::opentelemetry::trace::Tracer as _;
use monotelemetry_opentelemetry::opentelemetry::trace::TracerProvider as _;
use monotelemetry_opentelemetry::opentelemetry_sdk::trace::Sampler;
use monotelemetry_opentelemetry::opentelemetry_sdk::trace::SdkTracerProvider;
use monotelemetry_test::Recorder;
use opentelemetry_sdk::logs::InMemoryLogExporter;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use tracing_subscriber::layer::SubscriberExt as _;

#[test]
fn native_events_and_logs_follow_the_current_unsampled_span() {
    let records = Recorder::default();
    let app = Emitter::builder().sink(records.clone()).build();
    let _scope = app.scope().with("file_id", "F42").enter();
    monotelemetry_tracing::Translator::new().install().unwrap();
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOff)
        .with_span_processor(SpanEvents::default())
        .build();
    let tracer = provider.tracer("storage");
    let parent = tracer.start("read");
    let trace = parent.span_context().trace_id().to_string();
    let outer = parent.span_context().span_id().to_string();
    let _parent = Context::current_with_span(parent).attach();
    event!("file.opened");
    let inner;
    let local;
    {
        let child = tracer.start("lookup");
        inner = child.span_context().span_id().to_string();
        assert_ne!(outer, inner);
        let _child = Context::current_with_span(child).attach();
        event!(name: String::from("cache.miss"));
        tracing::info!("miss");
        log::Log::log(
            &monotelemetry_log::Translator::new(),
            &log::Record::builder()
                .level(log::Level::Warn)
                .args(format_args!("retry"))
                .build(),
        );
        local = tracing::info_span!("lookup");
        let mut request = http::Request::new(());
        monotelemetry_tower::propagate().inject_request(&mut request);
        assert_eq!(request.headers()["baggage"], "file_id=F42");
        let _override = Scope::current().with("trace_id", "local").enter();
        event!("explicit");
    }
    drop(local);
    let other = SpanEvents::default();
    provider.shutdown().unwrap();
    event!("file.read");
    drop(other);
    event!("detached");

    let events = records.take();
    assert_eq!(events.len(), 8);
    for (index, id) in [
        (0, &outer),
        (1, &inner),
        (2, &inner),
        (3, &inner),
        (5, &inner),
        (6, &outer),
    ] {
        assert_eq!(events[index].context.get("file_id"), Some("F42"));
        assert_eq!(events[index].context.get("trace_id"), Some(trace.as_str()));
        assert_eq!(events[index].context.get("span_id"), Some(id.as_str()));
    }
    assert_eq!(events[4].context.get("trace_id"), Some("local"));
    assert_eq!(events[4].context.get("span_id"), None);
    assert_eq!(events[5].name, "span");
    assert_eq!(events[7].context, Scope::current().context());
}

#[test]
fn tracing_spans_keep_their_original_otel_context_when_closed_elsewhere() {
    let subscriber =
        tracing_subscriber::registry().with(monotelemetry_tracing::Translator::new().layer());
    let _subscriber = tracing::subscriber::set_default(subscriber);
    let exporter = InMemoryLogExporter::default();
    let logs = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let records = Recorder::default();
    let app = Emitter::builder()
        .sink(SpanContextSink::new(records.clone()))
        .sink(OpenTelemetrySink::new(logs.clone()))
        .build();
    let _scope = app.scope().enter();
    let provider = SdkTracerProvider::builder().build();
    let tracer = provider.tracer("storage");
    let detached = tracing::info_span!("detached");
    let (first, moved, unbound) = tracer.in_span("first", |cx| {
        let first = cx.span().span_context().clone();
        (
            first,
            tracing::info_span!("read"),
            tracing::info_span!("write"),
        )
    });
    let second = tracer.in_span("second", |cx| {
        drop(moved);
        drop(detached);
        event!("still.in.second");
        cx.span().span_context().clone()
    });
    std::thread::spawn(move || drop(unbound)).join().unwrap();

    let events = records.take();
    let rows = exporter.get_emitted_logs().unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(events.len(), 4);
    for (index, span) in [(0, &first), (2, &second), (3, &first)] {
        let ctx = &events[index].context;
        assert_eq!(
            ctx.get("trace_id"),
            Some(span.trace_id().to_string().as_str())
        );
        assert_eq!(
            ctx.get("span_id"),
            Some(span.span_id().to_string().as_str())
        );
        let linked = rows[index].record.trace_context().unwrap();
        assert_eq!(linked.trace_id, span.trace_id());
        assert_eq!(linked.span_id, span.span_id());
        assert_eq!(linked.trace_flags, Some(span.trace_flags()));
    }
    assert!(events[1].context.is_empty());
    assert!(rows[1].record.trace_context().is_none());
    provider.shutdown().unwrap();
    logs.shutdown().unwrap();
}
