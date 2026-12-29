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

#![cfg(feature = "trace")]

use std::time::Duration;
use std::time::UNIX_EPOCH;

use monotelemetry::Emitter;
use monotelemetry::Timestamp;
use monotelemetry_opentelemetry::OpenTelemetrySink;
use monotelemetry_opentelemetry::SpanEvents;
use monotelemetry_test::Recorder;
use opentelemetry::Array;
use opentelemetry::Context;
use opentelemetry::InstrumentationScope;
use opentelemetry::KeyValue;
use opentelemetry::logs::AnyValue;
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
    let memory = Recorder::default();
    let app = Emitter::builder()
        .source("service", "comments")
        .sink(memory.clone())
        .sink(OpenTelemetrySink::with_scope(
            InstrumentationScope::builder("mtel").build(),
            logs.clone(),
        ))
        .build();
    let provider = SdkTracerProvider::builder()
        .with_max_events_per_span(1)
        .with_span_processor(SpanEvents::default())
        .build();
    let scope = InstrumentationScope::builder("publish")
        .with_version("1.7")
        .with_schema_url("https://opentelemetry.io/schemas/1.38.0")
        .with_attributes([KeyValue::new("area", "feed")])
        .build();
    let tracer = provider.tracer_with_scope(scope.clone());
    let start = UNIX_EPOCH + Duration::new(1_790_000_000, 42);
    let at = start + Duration::from_nanos(1);
    let end = start + Duration::from_nanos(2);
    let parent = {
        let _scope = app
            .scope()
            .with("post_id", "P42")
            .with("trace_id", "application-trace")
            .with("span_id", "application-span")
            .enter();
        tracer.start("POST")
    };
    let parent_id = parent.span_context().span_id().to_string();
    provider.force_flush().unwrap();
    let root = Context::new().with_span(parent);
    let mut child = {
        let _scope = app.scope().with("user_id", "U7").enter();
        tracer
            .span_builder("insert")
            .with_start_time(start)
            .with_kind(SpanKind::Client)
            .with_attributes([KeyValue::new("table", "comments")])
            .start_with_context(&tracer, &root)
    };
    let trace = child.span_context().clone();
    provider.force_flush().unwrap();
    provider.force_flush().unwrap();
    assert!(exporter.get_emitted_logs().unwrap().is_empty());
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
    child.add_event("discarded", vec![]);
    child.set_status(Status::error("conflict"));
    child.set_attribute(KeyValue::new("error.type", "Conflict"));
    child.set_attribute(KeyValue::new("http.response.status_code", 409_i64));
    child.set_attribute(KeyValue::new("body", "reserved"));
    child.set_attribute(KeyValue::new("context.user_id", "from-span"));
    child.set_attribute(KeyValue::new("rows", 0_i64));
    child.set_attribute(KeyValue::new("body.duration_s", 42_i64));
    let unrelated = app.scope().with("user_id", "U8");
    std::thread::spawn(move || {
        let _scope = unrelated.enter();
        child.end_with_timestamp(end);
    })
    .join()
    .unwrap();
    root.span().add_event(
        "log",
        vec![
            KeyValue::new("level", "error"),
            KeyValue::new("message", "queued"),
            KeyValue::new("code.file.path", "src/lib.rs"),
            KeyValue::new("code.line.number", 44_i64),
            KeyValue::new("exception.type", "QueueFull"),
            KeyValue::new("exception.message", "full"),
        ],
    );
    root.span().end();
    let events = memory.take();
    assert_eq!(events.len(), 6);
    assert_eq!(events[3].name, "span.started");
    assert_eq!(events[0].name, "span.started");
    assert_eq!(events[2].name, "span.ended");
    assert_eq!(events[4].name, "span.event");
    assert_eq!(events[4].body["event_name"], "log");
    assert_eq!(events[4].body["attributes"]["level"], "error");
    assert_eq!(events[4].body["attributes"]["message"], "queued");
    assert_eq!(events[5].name, "span.ended");
    assert_eq!(events[4].context.get("post_id"), Some("P42"));
    assert_eq!(events[0].body["kind"], "client");
    assert_eq!(events[0].body["trace_flags"], trace.trace_flags().to_u8());
    assert_eq!(events[2].body["trace_flags"], trace.trace_flags().to_u8());
    assert_eq!(events[0].body["parent_span_id"], parent_id);
    assert_eq!(events[0].body["attributes"]["table"], "comments");
    assert_eq!(events[1].name, "span.event");
    assert_eq!(events[1].body["event_name"], "comment.posted");
    assert_eq!(
        events[1].body["attributes"]["mentions"],
        serde_json::json!([1, 2])
    );
    assert!(!events[0].body.contains_key("duration_s"));
    assert_eq!(events[2].body["duration_s"], 2e-9);
    assert_eq!(events[2].body["span_name"], "insert");
    assert_eq!(events[2].body["attributes"]["rows"], 0);
    assert_eq!(events[2].body["status"], "error");
    assert_eq!(events[2].body["status_message"], "conflict");
    assert_eq!(events[2].body["dropped_events_count"], 1);
    assert_eq!(events[2].body["links"][0]["span_id"], parent_id);
    assert_eq!(events[2].body["links"][0]["trace_flags"], 1);
    assert_eq!(events[2].body["links"][0]["attributes"]["stale"], false);
    let records = exporter.get_emitted_logs().unwrap();
    assert_eq!(records.len(), events.len());
    assert!(records.iter().all(|log| log.instrumentation == scope));
    let attrs = |index: usize| {
        let mut attrs = std::collections::HashMap::new();
        for (key, value) in records[index].record.attributes_iter() {
            assert!(attrs.insert(key.as_str(), value).is_none());
        }
        attrs
    };
    assert_eq!(attrs(2)["error.type"], &AnyValue::from("Conflict"));
    assert_eq!(attrs(2)["http.response.status_code"], &AnyValue::Int(409));
    let AnyValue::Map(original) = attrs(2)["body.attributes"] else {
        panic!()
    };
    assert_eq!(original.len(), 3);
    assert_eq!(attrs(2)["body.duration_s"], &AnyValue::Double(2e-9));
    assert_eq!(original["body.duration_s"], AnyValue::Int(42));
    assert_eq!(original["body"], AnyValue::from("reserved"));
    assert_eq!(original["context.user_id"], AnyValue::from("from-span"));
    assert_eq!(attrs(2)["context.user_id"], &AnyValue::from("U7"));
    assert!(!attrs(4).keys().any(|key| key.starts_with("body.")));
    assert_eq!(attrs(4)["source.service"], &AnyValue::from("comments"));
    assert_eq!(events[2].body["attributes"]["body"], "reserved");
    assert_eq!(
        events[4].source.get_str("code_location").unwrap(),
        "src/lib.rs:44"
    );
    assert_eq!(attrs(4)["level"], &AnyValue::from("error"));
    assert_eq!(attrs(4)["message"], &AnyValue::from("queued"));
    assert_eq!(attrs(4)["exception.type"], &AnyValue::from("QueueFull"));
    assert_eq!(attrs(4)["exception.message"], &AnyValue::from("full"));
    assert_eq!(attrs(4)["code.line.number"], &AnyValue::Int(44));
    assert!(!attrs(4).contains_key("error.type"));
    for (i, time) in [(0, start), (1, at), (2, end)] {
        assert_eq!(events[i].source.get_str("component").unwrap(), "publish");
        assert_eq!(events[i].context.get("user_id"), Some("U7"));
        assert!(!attrs(i).contains_key("context.trace_id"));
        assert!(!attrs(i).contains_key("context.span_id"));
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
    for i in [3, 4, 5] {
        assert_eq!(events[i].context.get("trace_id"), Some("application-trace"));
        assert_eq!(
            attrs(i)["context.trace_id"],
            &AnyValue::from("application-trace")
        );
        assert_eq!(
            attrs(i)["context.span_id"],
            &AnyValue::from("application-span")
        );
        assert_eq!(events[i].context.get("span_id"), Some("application-span"));
        let record = &records[i].record;
        let linked = record.trace_context().unwrap();
        assert_eq!(linked.trace_id, trace.trace_id());
        assert_eq!(linked.span_id.to_string(), parent_id);
        assert!(record.severity_number().is_none());
        assert!(record.severity_text().is_none());
        assert_eq!(record.event_name(), Some(events[i].name));
        let body = if i == 4 { "log" } else { events[i].name };
        assert_eq!(record.body(), Some(&AnyValue::from(body)));
    }
    provider.shutdown().unwrap();
    logs.shutdown().unwrap();
}

#[test]
fn captured_spans_keep_conflicting_ids_without_filling_the_other_id() {
    let output = Recorder::default();
    let app = Emitter::builder().sink(output.clone()).build();
    let provider = SdkTracerProvider::builder()
        .with_span_processor(SpanEvents::default())
        .build();
    let tracer = provider.tracer("app");
    for key in ["trace_id", "span_id"] {
        let scope = app.scope().with(key, "local");
        let mut span = {
            let _guard = scope.enter();
            tracer.start("job")
        };
        span.add_event("step", vec![]);
        span.end();
        let events = output.take();
        assert_eq!(events.len(), 3);
        for event in events {
            assert_eq!(event.context, scope.context());
        }
    }
}

#[test]
fn span_events_keep_their_original_names_separate_from_attributes() {
    let exporter = InMemoryLogExporter::default();
    let logs = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let memory = Recorder::default();
    let app = Emitter::builder()
        .sink(memory.clone())
        .sink(OpenTelemetrySink::with_scope(
            InstrumentationScope::builder("app").build(),
            logs.clone(),
        ))
        .build();
    let provider = SdkTracerProvider::builder()
        .with_span_processor(SpanEvents::default())
        .build();
    {
        let _emitter = app.bind();
        let mut span = provider.tracer("worker").start("sync");
        span.add_event(
            String::from("job.sent"),
            vec![KeyValue::new("event_name", "from-user")],
        );
        span.add_event("job.sent", vec![KeyValue::new("count", 1_i64)]);
        span.end();
    }
    let events = memory.take();
    for event in &events[1..=2] {
        assert_eq!(event.name, "span.event");
        assert_eq!(event.body["event_name"], "job.sent");
    }
    assert_eq!(events[1].body["attributes"]["event_name"], "from-user");
    assert_eq!(events[2].body["attributes"]["count"], 1);
    let rows = exporter.get_emitted_logs().unwrap();
    assert_eq!(rows.len(), 4);
    for row in &rows[1..=2] {
        assert_eq!(row.record.event_name(), Some("span.event"));
        assert_eq!(row.record.body(), Some(&AnyValue::from("job.sent")));
    }
    let sent = &rows[1].record;
    let attrs: std::collections::HashMap<_, _> = sent
        .attributes_iter()
        .map(|(k, v)| (k.as_str(), v))
        .collect();
    assert_eq!(attrs["event_name"], &AnyValue::from("from-user"));
    assert!(!attrs.contains_key("body.event_name"));
    assert!(!attrs.contains_key("body.attributes"));
    assert!(
        !rows[2]
            .record
            .attributes_iter()
            .any(|(k, _)| k.as_str() == "event_name")
    );
    provider.shutdown().unwrap();
    logs.shutdown().unwrap();
}
