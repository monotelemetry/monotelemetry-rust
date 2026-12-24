#![cfg(feature = "trace")]

use std::time::Duration;
use std::time::UNIX_EPOCH;

use monotelemetry::Emitter;
use monotelemetry::MemorySink;
use monotelemetry::Timestamp;
use monotelemetry_otel::OtelSink;
use monotelemetry_otel::SpanEvents;
use opentelemetry::Array;
use opentelemetry::Context;
use opentelemetry::InstrumentationScope;
use opentelemetry::KeyValue;
use opentelemetry::trace::Span as _;
use opentelemetry::trace::SpanKind;
use opentelemetry::trace::Status;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry::trace::Tracer as _;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::logs::InMemoryLogExporter;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::trace::SdkTracerProvider;

#[test]
fn a_child_closed_on_another_thread_keeps_its_start_scope_and_otel_links() {
    let exporter = InMemoryLogExporter::default();
    let logs = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let memory = MemorySink::new();
    let app = Emitter::builder()
        .source("service", "comments")
        .sink(memory.clone())
        .sink(OtelSink::new(
            InstrumentationScope::builder("mtel").build(),
            logs.clone(),
        ))
        .build();
    let provider = SdkTracerProvider::builder()
        .with_span_processor(SpanEvents::default())
        .build();
    let tracer = provider.tracer("publish");
    let start = UNIX_EPOCH + Duration::new(1_790_000_000, 42);
    let at = start + Duration::from_nanos(1);
    let end = start + Duration::from_nanos(2);
    let parent = app
        .scope()
        .with("post_id", "P42")
        .with("trace_id", "application-trace")
        .with("span_id", "application-span")
        .run_sync(|| tracer.start("POST"));
    let parent_id = parent.span_context().span_id().to_string();
    let root = Context::new().with_span(parent);
    let mut child = app.scope().with("user_id", "U7").run_sync(|| {
        tracer
            .span_builder("insert")
            .with_start_time(start)
            .with_kind(SpanKind::Client)
            .with_attributes([KeyValue::new("table", "comments")])
            .start_with_context(&tracer, &root)
    });
    let trace = child.span_context().clone();
    child.add_link(
        root.span().span_context().clone(),
        vec![KeyValue::new("stale", false)],
    );
    child.add_event_with_timestamp(
        "comment.posted",
        at,
        vec![KeyValue::new(
            "mentions",
            opentelemetry::Value::Array(Array::I64(vec![1, 2])),
        )],
    );
    child.set_status(Status::error("conflict"));
    child.set_attribute(KeyValue::new("rows", 0_i64));
    let unrelated = app.scope().with("user_id", "U8");
    std::thread::spawn(move || unrelated.run_sync(|| child.end_with_timestamp(end)))
        .join()
        .unwrap();
    root.span().add_event(
        "log.record",
        vec![
            KeyValue::new("level", "error"),
            KeyValue::new("message", "queued"),
        ],
    );
    root.span().end();
    let events = memory.take();
    assert_eq!(events.len(), 6);
    assert_eq!(events[0].name, "span.started");
    assert_eq!(events[2].name, "span.ended");
    assert_eq!(events[3].name, "span.started");
    assert_eq!(events[4].name, "log.record");
    assert_eq!(events[4].body["level"], "error");
    assert_eq!(events[4].body["message"], "queued");
    assert_eq!(events[5].name, "span.ended");
    assert_eq!(events[4].context.get("post_id"), Some("P42"));
    assert_eq!(events[0].body["kind"], "client");
    assert_eq!(events[0].body["parent_span_id"], parent_id);
    assert_eq!(events[0].body["attributes"]["table"], "comments");
    assert_eq!(events[1].name, "comment.posted");
    assert_eq!(events[1].body["mentions"], serde_json::json!([1, 2]));
    assert_eq!(events[2].body["span_name"], "insert");
    assert_eq!(events[2].body["attributes"]["rows"], 0);
    assert_eq!(events[2].body["status"], "error");
    assert_eq!(events[2].body["status_message"], "conflict");
    assert_eq!(events[2].body["links"][0]["span_id"], parent_id);
    assert_eq!(events[2].body["links"][0]["attributes"]["stale"], false);
    let records = exporter.get_emitted_logs().unwrap();
    assert_eq!(records.len(), events.len());
    for (i, time) in [(0, start), (1, at), (2, end)] {
        assert_eq!(events[i].source.get("component"), Some("publish"));
        assert_eq!(events[i].context.get("user_id"), Some("U7"));
        assert_eq!(
            events[i].context.get("span_id").unwrap(),
            trace.span_id().to_string()
        );
        assert_eq!(
            events[i].context.get("trace_id").unwrap(),
            trace.trace_id().to_string()
        );
        assert_eq!(events[i].time, Timestamp::try_from(time).unwrap());
        let record = &records[i].record;
        assert_eq!(record.timestamp(), Some(time));
        let linked = record.trace_context().unwrap();
        assert_eq!(linked.trace_id, trace.trace_id());
        assert_eq!(linked.span_id, trace.span_id());
    }
    for i in 3..6 {
        assert_eq!(events[i].context.get("trace_id"), Some("application-trace"));
        assert_eq!(events[i].context.get("span_id"), Some("application-span"));
        let record = &records[i].record;
        let linked = record.trace_context().unwrap();
        assert_eq!(linked.trace_id, trace.trace_id());
        assert_eq!(linked.span_id.to_string(), parent_id);
        assert!(record.severity_number().is_none());
        assert!(record.severity_text().is_none());
        assert!(record.body().is_none());
    }
    provider.shutdown().unwrap();
    logs.shutdown().unwrap();
}
