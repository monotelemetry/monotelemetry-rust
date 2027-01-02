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

use std::sync::Arc;
use std::sync::OnceLock;

use monotelemetry::Context as EventContext;
use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry::event;
use monotelemetry_opentelemetry::OpenTelemetrySink;
use monotelemetry_opentelemetry::SpanContextSink;
use monotelemetry_opentelemetry::opentelemetry::Context;
use monotelemetry_opentelemetry::opentelemetry::logs::AnyValue;
use monotelemetry_opentelemetry::opentelemetry::logs::Severity;
use monotelemetry_opentelemetry::opentelemetry::trace::Span as _;
use monotelemetry_opentelemetry::opentelemetry::trace::TraceContextExt as _;
use monotelemetry_opentelemetry::opentelemetry::trace::Tracer as _;
use monotelemetry_opentelemetry::opentelemetry::trace::TracerProvider as _;
use monotelemetry_opentelemetry::opentelemetry_sdk::trace::Sampler;
use monotelemetry_opentelemetry::opentelemetry_sdk::trace::SdkTracerProvider;
use monotelemetry_opentelemetry::tracing_layer;
use monotelemetry_opentelemetry::tracing_opentelemetry;
use monotelemetry_opentelemetry::tracing_opentelemetry::OpenTelemetrySpanExt as _;
use monotelemetry_test::Recorder;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::logs::InMemoryLogExporter;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use opentelemetry_sdk::trace::SpanData;
use opentelemetry_sdk::trace::SpanExporter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::layer::SubscriberExt as _;

#[test]
fn only_wrapped_sinks_follow_the_current_unsampled_span() {
    let records = Recorder::default();
    let plain = Recorder::default();
    let app = Emitter::builder()
        .sink(plain.clone())
        .sink(SpanContextSink::new(records.clone()))
        .build();
    let _emitter = Scope::bind(app);
    let _scope = Scope::bind(EventContext::current().with("file_id", "F42"));
    let subscriber = tracing_subscriber::registry().with(monotelemetry_tracing::layer());
    let _subscriber = tracing::subscriber::set_default(subscriber);
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOff)
        .build();
    let tracer = provider.tracer("storage");
    let parent = tracer.start("read");
    let trace = parent.span_context().trace_id().to_string();
    let outer = parent.span_context().span_id().to_string();
    let parent = Context::current_with_span(parent).attach();
    event!("file.opened");
    let inner;
    let local;
    {
        let child = tracer.start("lookup");
        inner = child.span_context().span_id().to_string();
        assert_ne!(outer, inner);
        let _child = Context::current_with_span(child).attach();
        event!("cache.miss");
        tracing::info!("miss");
        log::Log::log(
            &monotelemetry_log::Translator::default(),
            &log::Record::builder()
                .level(log::Level::Warn)
                .args(format_args!("retry"))
                .build(),
        );
        local = tracing::info_span!("lookup");
        let mut request = http::Request::new(());
        propagation_tower::client_layer().inject_request(&mut request);
        assert_eq!(request.headers()["baggage"], "file_id=F42");
        let _override = Scope::bind(EventContext::current().with("trace_id", "local"));
        event!("explicit");
    }
    drop(local);
    event!("file.read");
    drop(parent);
    event!("detached");
    provider.shutdown().unwrap();

    let events = records.take();
    assert_eq!(events.len(), 8);
    let unwrapped = plain.take();
    assert_eq!(unwrapped.len(), events.len());
    for (index, event) in unwrapped.iter().enumerate() {
        assert_eq!(event.context.get("span_id"), None);
        assert_eq!(
            event.context.get("trace_id"),
            (index == 4).then_some("local")
        );
    }
    for (index, id) in [
        (0, &outer),
        (1, &inner),
        (2, &inner),
        (3, &inner),
        (6, &outer),
    ] {
        assert_eq!(events[index].context.get("file_id"), Some("F42"));
        assert_eq!(events[index].context.get("trace_id"), Some(trace.as_str()));
        assert_eq!(events[index].context.get("span_id"), Some(id.as_str()));
    }
    assert_eq!(events[4].context.get("trace_id"), Some("local"));
    assert_eq!(events[4].context.get("span_id"), None);
    assert_eq!(events[5].name, "span");
    assert_eq!(events[5].context, EventContext::current());
    assert_eq!(events[7].context, EventContext::current());
}

#[test]
fn tracing_summaries_never_inherit_the_span_active_at_close() {
    let subscriber = tracing_subscriber::registry().with(monotelemetry_tracing::layer());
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
    let _scope = Scope::bind(app);
    let provider = SdkTracerProvider::builder().build();
    let tracer = provider.tracer("storage");
    let detached = tracing::info_span!("detached");
    let (moved, unbound) = tracer.in_span("first", |_| {
        (tracing::info_span!("read"), tracing::info_span!("write"))
    });
    let second = tracer.in_span("second", |cx| {
        drop(moved);
        drop(detached);
        event!("span", message = "still.in.second");
        event!(
            "span",
            span_name = "manual",
            kind = "internal",
            duration_s = 1
        );
        cx.span().span_context().clone()
    });
    std::thread::spawn(move || drop(unbound)).join().unwrap();

    let events = records.take();
    let rows = exporter.get_emitted_logs().unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(events.len(), 4);
    let linked = rows[2].record.trace_context().unwrap();
    assert_eq!(linked.trace_id, second.trace_id());
    assert_eq!(linked.span_id, second.span_id());
    assert_eq!(linked.trace_flags, Some(second.trace_flags()));
    assert_eq!(
        events[2].context.get("span_id"),
        Some(second.span_id().to_string().as_str())
    );
    for index in [0, 1, 3] {
        assert_eq!(events[index].name, "span");
        assert!(!events[index].source.contains_key("instrumentation"));
        assert!(events[index].context.is_empty());
        assert!(rows[index].record.trace_context().is_none());
    }
    provider.shutdown().unwrap();
    logs.shutdown().unwrap();
}

#[test]
fn replay_uses_the_delivered_fields_after_capture() {
    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    let subscriber = tracing_subscriber::registry().with(monotelemetry_tracing::layer());
    tracing::subscriber::with_default(subscriber, || {
        let _guard = Scope::bind(app);
        tracing::warn!(name: "file.failed", level = 42, "log.level" = "business", message = "explicit", "retry");
        monotelemetry::event!("file.failed", level = "warn", message = "retry");
    });
    let [mut captured, direct]: [Event; 2] = events.take().try_into().unwrap();
    assert_eq!(captured.body.get("level").unwrap(), 42);
    assert_eq!(captured.body.get("log.level").unwrap(), "business");
    assert_eq!(captured.body.get("message").unwrap(), "explicit");
    assert_eq!(captured.body.len(), 3);
    assert!(!captured.source.contains_key("instrumentation"));
    let exporter = InMemoryLogExporter::default();
    let logs = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let sink = OpenTelemetrySink::new(logs.clone());
    captured.body.insert("message", "later".into());
    sink.emit(captured.clone());
    captured.body.remove("message");
    captured.body.remove("level");
    sink.emit(captured);
    sink.emit(direct);
    let rows = exporter.get_emitted_logs().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].record.severity_number(), None);
    assert_eq!(rows[0].record.body(), Some(&AnyValue::from("later")));
    let fields: std::collections::HashMap<_, _> = rows[0]
        .record
        .attributes_iter()
        .map(|(k, v)| (k.as_str(), v))
        .collect();
    assert_eq!(fields["body.level"], &AnyValue::Int(42));
    assert_eq!(fields["body.log.level"], &AnyValue::from("business"));
    assert_eq!(rows[1].record.severity_text(), None);
    assert_eq!(rows[1].record.body(), Some(&AnyValue::from("file.failed")));
    assert_eq!(rows[2].record.severity_number(), Some(Severity::Warn));
    assert_eq!(rows[2].record.body(), Some(&AnyValue::from("retry")));
    assert!(
        rows[2]
            .record
            .attributes_iter()
            .all(|(k, _)| !matches!(k.as_str(), "body.message" | "body.level"))
    );
    logs.shutdown().unwrap();
}

#[test]
fn tracing_preserves_nested_span_correlation() {
    let spans = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(spans.clone())
        .build();
    let otel = tracing_opentelemetry::layer().with_tracer(provider.tracer("storage"));
    let subscriber = tracing_subscriber::registry().with(tracing_layer(otel));
    let exporter = InMemoryLogExporter::default();
    let logs = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let plain = Recorder::default();
    let linked = Recorder::default();
    let app = Emitter::builder()
        .sink(SpanContextSink::new(linked.clone()))
        .sink(OpenTelemetrySink::new(logs.clone()))
        .sink(plain.clone())
        .build();
    tracing::subscriber::with_default(subscriber, || {
        let _emitter = Scope::bind(app);
        let _scope = Scope::bind(EventContext::current().with("file_id", "F42"));
        let _parent = tracing::info_span!("read", tenant = "north").entered();
        {
            let child = tracing::info_span!("lookup", attempt = tracing::field::Empty);
            let _guard = child.enter();
            child.record("attempt", 2);
            event!("cache.miss", level = "warn", message = "retry");
            tracing::warn!(name: "cache.retry", "retry");
        }
        event!("file.read");
    });

    let events = plain.take();
    let linked = linked.take();
    let rows = exporter.get_emitted_logs().unwrap();
    let finished = spans.get_finished_spans().unwrap();
    assert_eq!(finished.len(), 2);
    assert_eq!(events.len(), 5);
    assert_eq!(linked.len(), events.len());
    assert_eq!(rows.len(), events.len());
    assert_eq!(events[1].body, events[0].body);
    assert_eq!(events[2].body.get("attributes").unwrap()["attempt"], 2);
    assert_eq!(events[4].body.get("attributes").unwrap()["tenant"], "north");
    for (i, name) in [(2, "lookup"), (4, "read")] {
        assert_eq!(events[i].name, "span");
        assert_eq!(events[i].body.get("span_name").unwrap(), name);
    }
    for (i, name) in ["lookup", "lookup", "lookup", "read", "read"]
        .into_iter()
        .enumerate()
    {
        let span = finished.iter().find(|span| span.name == name).unwrap();
        let ids = rows[i].record.trace_context().unwrap();
        assert_eq!(ids.trace_id, span.span_context.trace_id());
        assert_eq!(ids.span_id, span.span_context.span_id());
        assert_eq!(
            linked[i].context.get("trace_id").unwrap(),
            ids.trace_id.to_string()
        );
        assert_eq!(
            linked[i].context.get("span_id").unwrap(),
            ids.span_id.to_string()
        );
        assert_eq!(events[i].context.get("file_id"), Some("F42"));
        if events[i].name == "span" {
            assert_eq!(events[i].context, linked[i].context);
            assert!(!events[i].body.contains_key("parent_span_id"));
        } else {
            assert_eq!(events[i].context.get("trace_id"), None);
            assert_eq!(events[i].context.get("span_id"), None);
        }
    }
    for row in &rows[..2] {
        assert_eq!(row.record.severity_number(), Some(Severity::Warn));
        assert_eq!(row.record.body(), Some(&AnyValue::from("retry")));
    }
    provider.shutdown().unwrap();
    logs.shutdown().unwrap();
}

#[test]
fn separate_layers_leave_summary_ids_unset_in_either_order() {
    let provider = SdkTracerProvider::builder().build();
    let exporter = InMemoryLogExporter::default();
    let logs = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let records = Recorder::default();
    let app = Emitter::builder()
        .sink(SpanContextSink::new(records.clone()))
        .sink(OpenTelemetrySink::new(logs.clone()))
        .build();
    let work = || {
        let _scope = Scope::bind(app.clone());
        let _parent = tracing::info_span!("read").entered();
        drop(tracing::info_span!("lookup"));
        event!("file.read");
        Context::current().span().span_context().clone()
    };

    let parents = [
        tracing::subscriber::with_default(
            tracing_subscriber::registry()
                .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("storage")))
                .with(monotelemetry_tracing::layer()),
            work,
        ),
        tracing::subscriber::with_default(
            tracing_subscriber::registry()
                .with(monotelemetry_tracing::layer())
                .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("storage"))),
            work,
        ),
    ];
    let events = records.take();
    let rows = exporter.get_emitted_logs().unwrap();
    assert_eq!(events.len(), 6);
    assert_eq!(rows.len(), 6);
    for (i, parent) in parents.into_iter().enumerate() {
        let events = &events[i * 3..];
        let rows = &rows[i * 3..];
        assert!(events[2].context.is_empty());
        assert!(rows[2].record.trace_context().is_none());
        assert_eq!(events[0].body.get("span_name").unwrap(), "lookup");
        assert_eq!(events[0].context.get("trace_id"), None);
        assert_eq!(events[0].context.get("span_id"), None);
        assert!(rows[0].record.trace_context().is_none());
        assert_eq!(
            events[1].context.get("span_id").unwrap(),
            parent.span_id().to_string()
        );
        assert_eq!(
            rows[1].record.trace_context().unwrap().span_id,
            parent.span_id()
        );
    }
    provider.shutdown().unwrap();
    logs.shutdown().unwrap();
}

#[test]
fn never_entered_span_uses_its_own_dispatch_and_late_parent_on_another_thread() {
    let spans = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(spans.clone())
        .build();
    let tracer = provider.tracer("storage");
    let otel = tracing_opentelemetry::layer().with_tracer(tracer.clone());
    let subscriber = tracing_subscriber::registry().with(tracing_layer(otel));
    let records = Recorder::default();
    let app = Emitter::builder().sink(records.clone()).build();
    let parent = tracer.start("source");
    let remote = parent.span_context().clone();
    let work = tracing::subscriber::with_default(subscriber, || {
        let span = tracing::info_span!(parent: None, "pending");
        span.set_parent(Context::new().with_remote_span_context(remote.clone()))
            .unwrap();
        span
    });
    std::thread::spawn(move || {
        tracer.in_span("worker", |cx| {
            let _emitter = Scope::bind(app);
            let _scope = Scope::bind(EventContext::current().with("file_id", "F42"));
            drop(work);
            assert_eq!(EventContext::current().get("file_id"), Some("F42"));
            assert_eq!(
                Context::current().span().span_context(),
                cx.span().span_context()
            );
        });
    })
    .join()
    .unwrap();

    let [event]: [Event; 1] = records.take().try_into().unwrap();
    let finished = spans.get_finished_spans().unwrap();
    let work = finished.iter().find(|span| span.name == "pending").unwrap();
    assert_eq!(work.parent_span_id, remote.span_id());
    assert_eq!(event.context.get("file_id"), Some("F42"));
    assert_eq!(
        event.context.get("trace_id").unwrap(),
        remote.trace_id().to_string()
    );
    assert_eq!(
        event.context.get("span_id").unwrap(),
        work.span_context.span_id().to_string()
    );
    drop(parent);
    provider.shutdown().unwrap();
}

#[test]
fn filtered_spans_have_no_ids_while_unsampled_spans_keep_their_own_ids() {
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOff)
        .build();
    let otel = tracing_opentelemetry::layer()
        .with_tracer(provider.tracer("storage"))
        .with_filter(filter_fn(|meta| meta.name() != "excluded"));
    let subscriber = tracing_subscriber::registry().with(tracing_layer(otel));
    let exporter = InMemoryLogExporter::default();
    let logs = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let app = Emitter::builder()
        .sink(OpenTelemetrySink::new(logs.clone()))
        .build();
    let parent = tracing::subscriber::with_default(subscriber, || {
        let _scope = Scope::bind(app);
        let _parent = tracing::info_span!("read").entered();
        drop(tracing::info_span!("excluded"));
        Context::current().span().span_context().clone()
    });

    let rows = exporter.get_emitted_logs().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows[0].record.trace_context().is_none());
    let linked = rows[1].record.trace_context().unwrap();
    assert_eq!(linked.trace_id, parent.trace_id());
    assert_eq!(linked.span_id, parent.span_id());
    assert!(!parent.is_sampled());
    assert_eq!(linked.trace_flags, None);
    provider.shutdown().unwrap();
    logs.shutdown().unwrap();
}

#[test]
fn capture_leaves_native_spans_and_resource_unchanged() {
    #[derive(Debug, Clone, Default)]
    struct Export {
        spans: InMemorySpanExporter,
        resource: Arc<OnceLock<Resource>>,
    }

    impl SpanExporter for Export {
        async fn export(&self, spans: Vec<SpanData>) -> OTelSdkResult {
            self.spans.export(spans).await
        }

        fn set_resource(&mut self, resource: &Resource) {
            self.resource.set(resource.clone()).unwrap();
        }
    }

    let run = |capture| {
        let export = Export::default();
        let provider = SdkTracerProvider::builder()
            .with_resource(
                Resource::builder_empty()
                    .with_service_name("native")
                    .build(),
            )
            .with_simple_exporter(export.clone())
            .build();
        let otel = tracing_opentelemetry::layer()
            .with_tracer(provider.tracer("storage"))
            .with_tracked_inactivity(false);
        let work = || {
            let span =
                tracing::info_span!("read", tenant = "native", bytes = tracing::field::Empty);
            let _guard = span.enter();
            span.record("bytes", 42);
            tracing::info!(chunk = 3, "reading");
        };
        if capture {
            tracing::subscriber::with_default(
                tracing_subscriber::registry().with(tracing_layer(otel)),
                work,
            );
        } else {
            tracing::subscriber::with_default(tracing_subscriber::registry().with(otel), work);
        }
        let [span]: [SpanData; 1] = export
            .spans
            .get_finished_spans()
            .unwrap()
            .try_into()
            .unwrap();
        provider.shutdown().unwrap();
        (span, export.resource.get().unwrap().clone())
    };
    let (native, resource) = run(false);
    let (unbound, _) = run(true);
    assert_eq!(unbound.attributes, native.attributes);
    assert_eq!(unbound.events.len(), native.events.len());
    let records = Recorder::default();
    let app = Emitter::builder()
        .source("service", "mtel")
        .sink(records.clone())
        .build();
    let _emitter = Scope::bind(app);
    let _scope = Scope::bind(
        EventContext::current()
            .with("tenant", "mtel")
            .with("request_id", "R1"),
    );
    let (captured, actual_resource) = run(true);
    assert_eq!(actual_resource, resource);
    assert_eq!(captured.name, native.name);
    assert_eq!(captured.span_kind, native.span_kind);
    assert_eq!(captured.status, native.status);
    assert_eq!(captured.attributes, native.attributes);
    assert_eq!(captured.instrumentation_scope, native.instrumentation_scope);
    assert_eq!(captured.parent_span_id, native.parent_span_id);
    assert_eq!(captured.links, native.links);
    assert_eq!(native.events.len(), 1);
    assert_eq!(captured.events.len(), 1);
    assert_eq!(captured.events[0].name, native.events[0].name);
    assert_eq!(captured.events[0].attributes, native.events[0].attributes);
    let [_, summary]: [Event; 2] = records.take().try_into().unwrap();
    assert_eq!(summary.context.get("tenant"), Some("mtel"));
    assert_eq!(summary.context.get("request_id"), Some("R1"));
    assert_eq!(
        summary.context.get("trace_id").unwrap(),
        captured.span_context.trace_id().to_string()
    );
    assert_eq!(
        summary.context.get("span_id").unwrap(),
        captured.span_context.span_id().to_string()
    );
}

#[test]
fn completion_preserves_explicit_ids_as_a_pair() {
    let provider = SdkTracerProvider::builder().build();
    let otel = tracing_opentelemetry::layer().with_tracer(provider.tracer("storage"));
    let subscriber = tracing_subscriber::registry().with(tracing_layer(otel));
    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    tracing::subscriber::with_default(subscriber, || {
        let _scope = Scope::bind(app);
        for key in ["trace_id", "span_id"] {
            let _scope = Scope::bind(EventContext::current().with(key, "local"));
            drop(tracing::info_span!("read"));
            let [summary]: [Event; 1] = events.take().try_into().unwrap();
            assert_eq!(summary.context, EventContext::current());
        }
        let _span = tracing::info_span!("request").entered();
        let trace_id = Context::current()
            .span()
            .span_context()
            .trace_id()
            .to_string();
        let _scope = Scope::bind(EventContext::current().with("trace_id", &trace_id));
        let child = tracing::info_span!("lookup");
        let child_id = child.context().span().span_context().span_id().to_string();
        drop(child);
        let [summary]: [Event; 1] = events.take().try_into().unwrap();
        assert_eq!(summary.context.get("trace_id").unwrap(), trace_id);
        assert_eq!(summary.context.get("span_id").unwrap(), child_id);
        assert_eq!(EventContext::current().get("span_id"), None);
    });
    provider.shutdown().unwrap();
}

#[test]
fn replayed_span_uses_only_the_delivered_id_pair() {
    let provider = SdkTracerProvider::builder().build();
    let tracer = provider.tracer("storage");
    let otel = tracing_opentelemetry::layer().with_tracer(tracer.clone());
    let subscriber = tracing_subscriber::registry().with(tracing_layer(otel));
    let records = Recorder::default();
    let app = Emitter::builder().sink(records.clone()).build();
    let original = tracing::subscriber::with_default(subscriber, || {
        let _guard = Scope::bind(app);
        let _span = tracing::info_span!("read").entered();
        Context::current().span().span_context().clone()
    });
    let [mut summary]: [Event; 1] = records.take().try_into().unwrap();
    let exporter = InMemoryLogExporter::default();
    let logs = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let sink = SpanContextSink::new(OpenTelemetrySink::new(logs.clone()));
    tracer.in_span("unrelated", |cx| {
        sink.emit(summary.clone());
        summary.context.remove("span_id");
        sink.emit(summary.clone());
        summary.context.insert("span_id", "0000000000000000");
        sink.emit(summary.clone());
        summary.context.insert("span_id", "bad");
        sink.emit(summary);
        assert_eq!(
            Context::current().span().span_context(),
            cx.span().span_context()
        );
    });
    let rows = exporter.get_emitted_logs().unwrap();
    assert_eq!(rows.len(), 4);
    let link = rows[0].record.trace_context().unwrap();
    assert_eq!(link.trace_id, original.trace_id());
    assert_eq!(link.span_id, original.span_id());
    for row in &rows[1..] {
        assert!(row.record.trace_context().is_none());
        assert!(
            row.record
                .attributes_iter()
                .any(|(key, _)| key.as_str() == "context.trace_id")
        );
    }
    logs.shutdown().unwrap();
    provider.shutdown().unwrap();
}

#[test]
fn native_span_ends_before_its_summary_reaches_the_sink() {
    struct CheckClosed(InMemorySpanExporter);

    impl Sink for CheckClosed {
        fn emit(&self, event: Event) {
            let spans = self.0.get_finished_spans().unwrap();
            assert_eq!(spans.len(), 1);
            assert_eq!(
                event.context.get("span_id").unwrap(),
                spans[0].span_context.span_id().to_string()
            );
        }
    }

    let spans = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(spans.clone())
        .build();
    let otel = tracing_opentelemetry::layer().with_tracer(provider.tracer("storage"));
    let subscriber = tracing_subscriber::registry().with(tracing_layer(otel));
    let records = Recorder::default();
    let app = Emitter::builder()
        .sink(CheckClosed(spans))
        .sink(records.clone())
        .build();
    let _guard = Scope::bind(app);
    tracing::subscriber::with_default(subscriber, || drop(tracing::info_span!("unused")));
    assert_eq!(records.take().len(), 1);
    provider.shutdown().unwrap();
}

#[test]
fn forwarding_to_a_span_context_sink_captures_ids_before_queueing() {
    struct Forward<S>(S);

    impl<S: Sink> Sink for Forward<S> {
        fn emit(&self, event: Event) {
            self.0.emit(event);
        }
    }

    let queue = Recorder::default();
    let app = Emitter::builder()
        .sink(Forward(SpanContextSink::new(queue.clone())))
        .build();
    let provider = SdkTracerProvider::builder().build();
    let ids = provider.tracer("storage").in_span("read", |cx| {
        event!(app, "file.read");
        cx.span().span_context().clone()
    });
    let [event]: [Event; 1] = queue.take().try_into().unwrap();
    assert_eq!(
        event.context.get("trace_id").unwrap(),
        ids.trace_id().to_string()
    );
    assert_eq!(
        event.context.get("span_id").unwrap(),
        ids.span_id().to_string()
    );
    provider.shutdown().unwrap();
}
