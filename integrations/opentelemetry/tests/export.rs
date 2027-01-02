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

use std::collections::HashMap;

use log::Log as _;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry::event;
use monotelemetry::event::Body;
use monotelemetry::event::Value;
use monotelemetry::sink::MapSink;
use monotelemetry_core::dispatch;
use monotelemetry_opentelemetry::OpenTelemetrySink;
use monotelemetry_opentelemetry::SpanContextSink;
use monotelemetry_test::Recorder;
use monotelemetry_tracecontext::TraceIdSink;
use opentelemetry::InstrumentationScope;
use opentelemetry::Key;
use opentelemetry::logs::AnyValue;
use opentelemetry::logs::Severity;
use opentelemetry::trace::Span as _;
use opentelemetry::trace::SpanContext;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry::trace::Tracer as _;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::logs::InMemoryLogExporter;
use opentelemetry_sdk::logs::SdkLogRecord;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracecontext::propagation;

fn capture(emit: impl FnOnce(&Scope)) -> Vec<SdkLogRecord> {
    let exporter = InMemoryLogExporter::default();
    let provider = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let emitter = Emitter::builder()
        .sink(OpenTelemetrySink::new(provider))
        .build();
    let scope = Scope::current().with(emitter);
    emit(&scope);
    exporter
        .get_emitted_logs()
        .unwrap()
        .into_iter()
        .map(|log| log.record)
        .collect()
}

fn attributes(record: &SdkLogRecord) -> HashMap<&str, &AnyValue> {
    let mut attrs = HashMap::new();
    for (key, value) in record.attributes_iter() {
        assert!(attrs.insert(key.as_str(), value).is_none(), "{key}");
    }
    attrs
}

fn group(record: &SdkLogRecord, name: &str) -> HashMap<String, AnyValue> {
    let attrs = attributes(record);
    assert!(!attrs.contains_key(name));
    let prefix = format!("{name}.");
    attrs
        .into_iter()
        .filter_map(|(key, value)| Some((key.strip_prefix(&prefix)?.to_owned(), value.clone())))
        .collect()
}

#[test]
fn explicit_log_fields_override_the_native_level_and_message() {
    let records = capture(|ctx| {
        let _guard = ctx.enter();
        monotelemetry_log::Translator::default().log(
            &log::Record::builder()
                .level(log::Level::Warn)
                .args(format_args!("retry"))
                .key_values(&[
                    ("level", log::kv::Value::from("info")),
                    ("message", log::kv::Value::from("custom")),
                ])
                .build(),
        );
    });
    let record = &records[0];
    assert!(group(record, "body").is_empty());
    assert_eq!(record.severity_number(), Some(Severity::Info));
    assert_eq!(record.body(), Some(&AnyValue::from("custom")));
}

#[test]
fn opentelemetry_suppression_skips_field_evaluation_without_silencing_other_sinks() {
    let exporter = InMemoryLogExporter::default();
    let provider = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let sink =
        OpenTelemetrySink::new(provider).with_scope(InstrumentationScope::builder("app").build());
    let only_opentelemetry = Emitter::builder().sink(sink.clone()).build();
    let memory = Recorder::default();
    let both = Emitter::builder().sink(sink).sink(memory.clone()).build();

    {
        let _guard = opentelemetry::Context::enter_telemetry_suppressed_scope();
        let mut evaluated = false;
        monotelemetry::event!(
            only_opentelemetry,
            "export",
            bytes = {
                evaluated = true;
                42
            }
        );
        assert!(!evaluated);
        monotelemetry::event!(both, "transport");
    }
    monotelemetry::event!(only_opentelemetry, "business");

    let events = memory.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "transport");
    let logs = exporter.get_emitted_logs().unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].record.event_name(), Some("business"));
}

#[test]
fn application_controls_a_shared_provider_across_scopes() {
    let exporter = InMemoryLogExporter::default();
    let shop = Emitter::builder()
        .source("env", "prod")
        .source("deployment_environment", "development")
        .source("location", "rack:12")
        .source("version", "protocol-v1")
        .source("instance_id", "i1")
        .source("region", "north")
        .source("zone", "private")
        .source("cluster", "orders")
        .source("namespace", "billing")
        .source("pod", "group-a")
        .source("container", "invoices");
    let shop = shop
        .source("service", "checkout")
        .source("service_version", "2.4.1")
        .source("service_instance_id", "worker-1")
        .source("environment", "prod")
        .source("host", "node-a")
        .source("host.name", "node-b")
        .source("cloud_region", "west")
        .source("cloud_availability_zone", "west-1")
        .source("k8s_cluster", "c")
        .source("k8s_namespace", "payments")
        .source("k8s_pod", "pod-a")
        .source("k8s_container", "app")
        .source("process_id", "0017")
        .source("error.type", "business")
        .source(
            "node",
            serde_json::json!({"primary":true,"count":3,"roles":["db"]}),
        );
    let (sink, provider) = OpenTelemetrySink::from_source(
        shop.as_ref(),
        SdkLoggerProvider::builder().with_batch_exporter(exporter.clone()),
    );
    let app = InstrumentationScope::builder("app")
        .with_version("1.0")
        .build();
    let audit = InstrumentationScope::builder("audit").build();
    let shop = shop.sink(sink.clone().with_scope(app.clone())).build();
    monotelemetry::event!(shop, "checkout.finished");
    drop(shop);
    let emitter = Emitter::builder()
        .source("environment", "prod")
        .source("process_id", 17)
        .source("service", "audit")
        .source("service_version", false)
        .sink(sink.with_scope(audit.clone()))
        .build();
    monotelemetry::event!(emitter, "audit.append");

    provider.force_flush().unwrap();
    let logs = exporter.get_emitted_logs().unwrap();
    assert_eq!(logs.len(), 2);
    assert_eq!(logs[0].instrumentation, app);
    assert_eq!(logs[1].instrumentation, audit);
    assert_eq!(logs[0].record.event_name(), Some("checkout.finished"));
    assert_eq!(logs[1].record.event_name(), Some("audit.append"));
    for log in logs {
        assert_eq!(
            log.resource.get(&Key::new("service.name")),
            Some("checkout".into())
        );
        assert_eq!(
            log.resource.get(&Key::new("deployment.environment.name")),
            Some("prod".into())
        );
        let source = group(&log.record, "source");
        assert!(!source.contains_key("environment"));
        assert!(!source.contains_key("process_id"));
        assert!(!source.contains_key("code_location"));
        if log.record.event_name() == Some("checkout.finished") {
            assert!(!source.contains_key("service"));
            assert!(!source.contains_key("host.name"));
            assert_eq!(source["host"], AnyValue::from("node-a"));
            assert_eq!(source["env"], AnyValue::from("prod"));
            assert_eq!(
                source["deployment_environment"],
                AnyValue::from("development")
            );
            assert_eq!(source["location"], AnyValue::from("rack:12"));
            assert_eq!(source["version"], AnyValue::from("protocol-v1"));
            assert_eq!(source["instance_id"], AnyValue::from("i1"));
            assert_eq!(source["region"], AnyValue::from("north"));
            assert_eq!(source["zone"], AnyValue::from("private"));
            for (key, expected) in [
                ("cluster", "orders"),
                ("namespace", "billing"),
                ("pod", "group-a"),
                ("container", "invoices"),
            ] {
                assert_eq!(source[key], AnyValue::from(expected));
                assert!(!source.contains_key(format!("k8s_{key}").as_str()));
            }
            let AnyValue::Map(node) = &source["node"] else {
                panic!()
            };
            assert_eq!(node["primary"], AnyValue::Boolean(true));
            assert_eq!(node["count"], AnyValue::Int(3));
            assert!(matches!(node["roles"], AnyValue::ListAny(_)));
        } else {
            assert_eq!(source["service"], AnyValue::from("audit"));
            assert_eq!(source["service_version"], AnyValue::Boolean(false));
        }
        assert_eq!(
            log.resource.get(&Key::new("process.pid")),
            Some(17_i64.into())
        );
        for key in [
            "component",
            "code_location",
            "error.type",
            "env",
            "instance_id",
            "region",
            "zone",
            "cluster",
            "namespace",
            "pod",
            "container",
            "version",
            "location",
            "deployment_environment",
        ] {
            assert_eq!(log.resource.get(&Key::new(key)), None);
        }
        for (key, expected) in [
            ("service.version", "2.4.1"),
            ("service.instance.id", "worker-1"),
            ("host.name", "node-b"),
            ("cloud.region", "west"),
            ("cloud.availability_zone", "west-1"),
            ("k8s.cluster.name", "c"),
            ("k8s.namespace.name", "payments"),
            ("k8s.pod.name", "pod-a"),
            ("k8s.container.name", "app"),
        ] {
            assert_eq!(log.resource.get(&Key::new(key)), Some(expected.into()));
        }
    }
    provider.shutdown().unwrap();
    assert!(exporter.is_shutdown_called());
}

#[test]
fn callsite_fields_in_source_context_and_body_remain_independent() {
    let line = std::cell::Cell::new(0);
    let records = capture(|scope| {
        let _scope = scope
            .with(
                Context::from(scope)
                    .with("source", "upstream")
                    .with("component", "outside")
                    .with("code.line.number", "shadowed"),
            )
            .enter();
        line.set(line!() + 1);
        monotelemetry::event!("native");
        monotelemetry::event!(
            "custom",
            source = "customer",
            component = "inside",
            "code.file.path" = "db.rs",
            "code.line.number" = 12
        );
    });
    let attrs = attributes(&records[0]);
    assert_eq!(attrs.len(), 6);
    assert!(group(&records[0], "body").is_empty());
    assert_eq!(
        group(&records[0], "context")["source"],
        AnyValue::from("upstream")
    );
    assert!(records[0].target().is_none());
    assert_eq!(attrs["source.component"], &AnyValue::from(module_path!()));
    assert_eq!(attrs["code.file.path"], &AnyValue::from(file!()));
    assert_eq!(
        attrs["code.line.number"],
        &AnyValue::Int(i64::from(line.get()))
    );
    let attrs = attributes(&records[1]);
    assert_eq!(attrs.len(), 10);
    assert_eq!(attrs["code.file.path"], &AnyValue::from(file!()));
    assert!(records[1].target().is_none());
    assert_eq!(attrs["source.component"], &AnyValue::from(module_path!()));
    let context = group(&records[1], "context");
    assert_eq!(context["source"], AnyValue::from("upstream"));
    assert_eq!(context["component"], AnyValue::from("outside"));
    let body = group(&records[1], "body");
    assert_eq!(body["source"], AnyValue::from("customer"));
    assert_eq!(body["component"], AnyValue::from("inside"));
    assert_eq!(body["code.file.path"], AnyValue::from("db.rs"));
    assert_eq!(body["code.line.number"], AnyValue::Int(12));
}

#[test]
fn locations_preserve_drive_letters_and_skip_incomplete_coordinates() {
    let exporter = InMemoryLogExporter::default();
    let provider = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let sink =
        OpenTelemetrySink::new(provider).with_scope(InstrumentationScope::builder("db").build());
    let locations = [
        r"C:\src\db.rs:42",
        "pool.rs",
        ":7",
        "a:0",
        "a:+2",
        "a:no",
        "a:12:3",
        "a::5",
    ];
    for location in locations {
        let emitter = Emitter::builder()
            .source("component", "driver")
            .source("code_location", location);
        let _emitter = Scope::bind(emitter.sink(sink.clone()).build());
        dispatch::prepare("query")
            .unwrap()
            .emit(|_, _| Body::default());
    }
    let logs = exporter.get_emitted_logs().unwrap();
    let attrs = attributes(&logs[0].record);
    assert!(logs[0].record.target().is_none());
    assert_eq!(attrs["source.component"], &AnyValue::from("driver"));
    assert_eq!(attrs["code.file.path"], &AnyValue::from(r"C:\src\db.rs"));
    assert_eq!(attrs["code.line.number"], &AnyValue::Int(42));
    assert!(!group(&logs[0].record, "source").contains_key("code_location"));
    for (log, location) in logs.iter().zip(locations).skip(1) {
        let attrs = attributes(&log.record);
        assert!(!attrs.contains_key("code.file.path"));
        assert!(!attrs.contains_key("code.line.number"));
        assert_eq!(
            group(&log.record, "source")["code_location"],
            AnyValue::from(location)
        );
    }
}

#[test]
fn typed_fields_and_trace_context_reach_the_exporter_without_duplicate_keys() {
    let records = capture(|ctx| {
        let _scope = ctx
            .with(
                Context::from(ctx)
                    .with("tenant", "outside")
                    .with("trace_id", "11".repeat(16))
                    .with("span_id", "22".repeat(8))
                    .with("trace_flags", "01")
                    .with("code.file.path", "shadowed"),
            )
            .enter();
        #[derive(serde::Serialize)]
        struct Detail {
            code: u16,
            buckets: [i16; 4],
        }
        monotelemetry::event!(
            "checkout.finished",
            message = "processed 2",
            tenant = "inside",
            "code.file.path" = "a.rs",
            "code.line.number" = 4,
            parent_id = "parent",
            detail = Detail {
                code: 200,
                buckets: [-7, 0, 128, 300]
            }
        );
        monotelemetry::event!(
            "checkout.declined",
            reason = "expired",
            tenant = "inside",
            "code.file.path" = "a.rs",
            "code.line.number" = 4,
            parent_id = "parent",
            detail = serde_json::json!({"code": 200, "buckets": [-7, 0, 128, 300]})
        );
    });
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].body(), Some(&AnyValue::from("processed 2")));
    assert!(!group(&records[0], "body").contains_key("message"));
    assert_eq!(
        records[1].body(),
        Some(&AnyValue::from("checkout.declined"))
    );
    assert_eq!(
        group(&records[1], "body")["reason"],
        AnyValue::from("expired")
    );
    let buckets = [-7, 0, 128, 300].into_iter().collect::<AnyValue>();
    let detail = [("code", 200.into()), ("buckets", buckets)]
        .into_iter()
        .collect::<AnyValue>();
    for (record, count) in records.into_iter().zip([10, 11]) {
        assert!(record.severity_number().is_none());
        assert!(record.severity_text().is_none());
        let ids = record.trace_context().unwrap();
        assert_eq!(ids.span_id.to_string(), "22".repeat(8));
        assert_eq!(ids.trace_id.to_string(), "11".repeat(16));
        assert!(ids.trace_flags.is_none());
        let attrs = attributes(&record);
        if record.target().is_some() {
            assert_eq!(attrs.len(), count);
            assert_eq!(record.target().unwrap().as_ref(), module_path!());
        } else {
            assert_eq!(attrs.len(), count + 1);
            assert_eq!(attrs["source.component"], &AnyValue::from(module_path!()));
        }
        let context = group(&record, "context");
        assert!(!context.contains_key("span_id"));
        assert!(!context.contains_key("trace_id"));
        assert_eq!(context["trace_flags"], AnyValue::from("01"));
        assert_eq!(context["tenant"], AnyValue::from("outside"));
        let body = group(&record, "body");
        assert_eq!(body["parent_id"], AnyValue::from("parent"));
        assert_eq!(body["tenant"], AnyValue::from("inside"));
        assert_eq!(body["code.file.path"], AnyValue::from("a.rs"));
        assert_eq!(body["code.line.number"], AnyValue::Int(4));
        assert_eq!(body["detail"], detail);
    }
}

#[test]
fn recorded_ids_take_precedence_without_mixing_spans() {
    let provider = SdkTracerProvider::builder().build();
    let span = provider.tracer("app").start("request");
    let active = span.span_context().clone();
    let _guard = opentelemetry::Context::current_with_span(span).attach();
    let records = capture(|ctx| {
        {
            let _scope = ctx.enter();
            monotelemetry::event!("auto");
        }
        {
            let _scope = ctx
                .with(Context::from(ctx).with("trace_id", active.trace_id()))
                .enter();
            monotelemetry::event!("matching", span_id = "aaaaaaaaaaaaaaaa");
        }
        {
            let _scope = ctx
                .with(Context::from(ctx).with("trace_id", "11".repeat(16)))
                .enter();
            monotelemetry::event!("different");
        }
        let _scope = ctx.enter();
        {
            let _matching = Scope::bind(
                Context::current()
                    .with("trace_id", active.trace_id())
                    .with("span_id", active.span_id()),
            );
            monotelemetry::event!("matching.pair");
        }
        let _other = Scope::bind(
            Context::current()
                .with("trace_id", "11".repeat(16))
                .with("span_id", "22".repeat(8)),
        );
        monotelemetry::event!("other", trace_flags = 3);
        monotelemetry::event!(
            "span",
            span_name = "save",
            kind = "internal",
            trace_flags = 3
        );
        monotelemetry::event!(
            "span",
            span_name = "save",
            kind = "internal",
            trace_flags = 256
        );
    });
    assert_eq!(records.len(), 7);
    for record in [&records[0], &records[3]] {
        let trace = record.trace_context().unwrap();
        assert_eq!(trace.trace_id, active.trace_id());
        assert_eq!(trace.span_id, active.span_id());
        assert_eq!(trace.trace_flags, Some(active.trace_flags()));
    }
    for record in &records[1..3] {
        assert!(record.trace_context().is_none());
        assert!(group(record, "context").contains_key("trace_id"));
    }
    for record in &records[4..] {
        let trace = record.trace_context().unwrap();
        assert_eq!(trace.trace_id.to_string(), "11".repeat(16));
        assert_eq!(trace.span_id.to_string(), "22".repeat(8));
    }
    assert!(records[4].trace_context().unwrap().trace_flags.is_none());
    assert_eq!(group(&records[4], "body")["trace_flags"], AnyValue::Int(3));
    assert_eq!(
        records[5]
            .trace_context()
            .unwrap()
            .trace_flags
            .unwrap()
            .to_u8(),
        3
    );
    assert!(!group(&records[5], "body").contains_key("trace_flags"));
    assert!(records[6].trace_context().unwrap().trace_flags.is_none());
    assert_eq!(
        group(&records[6], "body")["trace_flags"],
        AnyValue::Int(256)
    );
    assert_eq!(
        group(&records[1], "body")["span_id"],
        AnyValue::from("aaaaaaaaaaaaaaaa")
    );
    assert_eq!(
        group(&records[2], "context")["trace_id"],
        AnyValue::from("11".repeat(16))
    );
    let _invalid = opentelemetry::Context::current()
        .with_remote_span_context(SpanContext::NONE)
        .attach();
    let records = capture(|ctx| {
        let _scope = ctx.enter();
        monotelemetry::event!("invalid");
    });
    assert!(records[0].trace_context().is_none());
}

#[test]
fn native_events_and_captured_logs_use_the_same_fields() {
    let levels = [
        (log::Level::Trace, Severity::Trace),
        (log::Level::Debug, Severity::Debug),
        (log::Level::Info, Severity::Info),
        (log::Level::Warn, Severity::Warn),
        (log::Level::Error, Severity::Error),
    ];
    let translator = monotelemetry_log::Translator::default();
    let records = capture(|ctx| {
        let _scope = ctx.enter();
        for (level, _) in levels {
            translator.log(
                &log::Record::builder()
                    .target(module_path!())
                    .level(level)
                    .args(format_args!("queued"))
                    .build(),
            );
        }
        monotelemetry::event!("job.queued", level = "INFO", message = "queued");
    });
    assert_eq!(records.len(), levels.len() + 1);
    for (log, (level, severity)) in records.iter().zip(levels) {
        assert_eq!(log.event_name(), Some("log"));
        assert!(group(log, "body").is_empty());
        assert!(!group(log, "source").contains_key("component"));
        assert_eq!(log.body(), Some(&AnyValue::from("queued")));
        assert_eq!(log.severity_number(), Some(severity));
        assert_eq!(log.severity_text(), Some(level.as_str()));
    }
    let event = records.last().unwrap();
    assert_eq!(event.event_name(), Some("job.queued"));
    assert_eq!(event.body(), Some(&AnyValue::from("queued")));
    assert_eq!(event.severity_number(), Some(Severity::Info));
    assert_eq!(event.severity_text(), Some("INFO"));
    assert_eq!(event.target().unwrap().as_ref(), module_path!());
    assert!(group(event, "body").is_empty());
}

#[test]
fn unrecognized_log_fields_remain_attributes() {
    let records = capture(|ctx| {
        let _guard = ctx.enter();
        monotelemetry::event!("log", level = 42, message = false);
        monotelemetry::event!("span", level = "admin", message = u64::MAX);
    });
    for record in &records {
        assert_eq!(record.severity_number(), None);
        assert_eq!(record.severity_text(), None);
        assert_eq!(
            record.body(),
            Some(&AnyValue::from(record.event_name().unwrap()))
        );
    }
    let fields = group(&records[0], "body");
    assert_eq!(fields["level"], AnyValue::Int(42));
    assert_eq!(fields["message"], AnyValue::Boolean(false));
    let fields = group(&records[1], "body");
    assert_eq!(fields["level"], AnyValue::from("admin"));
    assert_eq!(fields["message"], AnyValue::from(u64::MAX.to_string()));
}

#[test]
fn direct_and_captured_errors_use_the_same_body_field() {
    let translator = monotelemetry_log::Translator::default();
    let records = capture(|scope| {
        let _scope = scope.enter();
        let error = std::io::Error::other("offline");
        for key in ["error", "reason"] {
            translator.log(
                &log::Record::builder()
                    .level(log::Level::Error)
                    .target("backend")
                    .key_values(&[(key, log::kv::Value::from_dyn_error(&error))])
                    .args(format_args!("retry"))
                    .build(),
            );
        }
        monotelemetry::event!(
            "exception",
            error = format_args!("{error}"),
            "exception.type" = "Local",
            "error.type" = "domain"
        );
    });
    assert_eq!(records.len(), 3);
    assert_eq!(records[0].target().unwrap().as_ref(), "backend");
    assert_eq!(
        attributes(&records[0])["exception.message"],
        &AnyValue::from("offline")
    );
    assert!(group(&records[0], "body").is_empty());
    assert_eq!(
        attributes(&records[2])["exception.message"],
        &AnyValue::from("offline")
    );
    assert_eq!(
        group(&records[1], "body")["reason"],
        AnyValue::from("offline")
    );
    assert!(!attributes(&records[1]).contains_key("exception.message"));
    assert_eq!(
        group(&records[2], "body")["error.type"],
        AnyValue::from("domain")
    );
    for log in records {
        assert!(log.observed_timestamp().is_some());
        assert!(!attributes(&log).contains_key("error.type"));
        assert!(!attributes(&log).contains_key("exception.type"));
    }
}

#[test]
fn direct_emission_uses_the_native_name_and_preserves_invalid_ids_and_large_integers() {
    let records = capture(|ctx| {
        let _scope = ctx.enter();
        dispatch::prepare("db.pool").unwrap().emit(|_, context| {
            context.insert("trace_id", "00".repeat(16));
            context.insert("span_id", "22".repeat(8));
            context.insert("trace_flags", "01");
            Body::from([("total", u64::MAX.into()), ("missing", Value::Null)])
        });
        monotelemetry::event!("db.pool");
    });
    assert_eq!(records.len(), 2);
    for record in &records {
        assert_eq!(record.event_name(), Some("db.pool"));
        assert!(!attributes(record).contains_key("event.name"));
    }
    assert!(records[0].trace_context().is_none());
    let context = group(&records[0], "context");
    assert_eq!(context["trace_id"], AnyValue::from("00".repeat(16)));
    assert_eq!(context["span_id"], AnyValue::from("22".repeat(8)));
    assert_eq!(context["trace_flags"], AnyValue::from("01"));
    let body = group(&records[0], "body");
    assert_eq!(body["total"], AnyValue::from(u64::MAX.to_string()));
    assert_eq!(body["missing"], AnyValue::from("null"));
}

#[test]
fn name_and_callsite_attributes_are_exported_verbatim() {
    let records = capture(|ctx| {
        let callsite = serde_json::json!({"file":"db.rs","line":10});
        let _scope = ctx.enter();
        dispatch::prepare("db.pool").unwrap().emit(|_, context| {
            context.insert("monotelemetry.event.name", "context");
            Body::from([
                ("event.name", "query".into()),
                ("callsite", event::capture(&callsite)),
            ])
        });
    });
    assert_eq!(records[0].event_name(), Some("db.pool"));
    let attrs = attributes(&records[0]);
    let body = group(&records[0], "body");
    assert_eq!(body["event.name"], AnyValue::from("query"));
    assert_eq!(
        group(&records[0], "context")["monotelemetry.event.name"],
        AnyValue::from("context")
    );
    assert!(matches!(body["callsite"], AnyValue::Map(_)));
    assert!(!attrs.contains_key("code.file.path"));
    assert!(!attrs.contains_key("code.line.number"));
}

#[test]
fn rewritten_logs_only_export_the_remaining_error_field() {
    struct Filter(OpenTelemetrySink);

    impl Sink for Filter {
        fn emit(&self, event: Event) {
            let fields = [
                ("other", Value::from("unrelated")),
                ("error", Value::from("filtered")),
            ];
            for body in [&fields[..], &fields[..1]] {
                self.0.emit(Event {
                    body: body.iter().cloned().collect(),
                    ..event.clone()
                });
            }
        }
    }

    let exporter = InMemoryLogExporter::default();
    let provider = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let sink = OpenTelemetrySink::new(provider.clone())
        .with_scope(InstrumentationScope::builder("app").build());
    let app = Emitter::builder().sink(Filter(sink)).build();
    {
        let _emitter = Scope::bind(app);
        let error = std::io::Error::other("offline");
        monotelemetry_log::Translator::default().log(
            &log::Record::builder()
                .level(log::Level::Error)
                .key_values(&[("error", log::kv::Value::from_dyn_error(&error))])
                .args(format_args!("retry"))
                .build(),
        );
    }
    let logs = exporter.get_emitted_logs().unwrap();
    assert_eq!(logs.len(), 2);
    for log in &logs {
        assert_eq!(log.record.body(), Some(&AnyValue::from("log")));
    }
    assert_eq!(
        attributes(&logs[0].record)["exception.message"],
        &AnyValue::from("filtered")
    );
    assert!(!attributes(&logs[1].record).contains_key("exception.message"));
    provider.shutdown().unwrap();
}

#[test]
fn an_application_event_named_span_event_keeps_its_own_body() {
    let records = capture(|ctx| {
        let _scope = ctx.enter();
        dispatch::prepare("span.event")
            .unwrap()
            .emit(|_, _| Body::from([("event_name", "user".into())]));
    });
    let record = &records[0];
    assert_eq!(record.event_name(), Some("span.event"));
    assert_eq!(record.body(), Some(&AnyValue::from("span.event")));
    assert_eq!(group(record, "body")["event_name"], AnyValue::from("user"));
}

#[test]
fn mapping_preserves_literal_names_for_opentelemetry() {
    let exporter = InMemoryLogExporter::default();
    let provider = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let sink = MapSink::new(OpenTelemetrySink::new(provider), |mut event| {
        if event.name == "internal" {
            event.name = "public";
        }
        event
    });
    let emitter = Emitter::builder().sink(sink).build();
    monotelemetry::event!(emitter, "comment.posted");
    monotelemetry::event!(emitter, "internal");
    let logs = exporter.get_emitted_logs().unwrap();
    assert_eq!(logs[0].record.event_name(), Some("comment.posted"));
    assert_eq!(logs[1].record.event_name(), Some("public"));
}

#[test]
fn span_context_fills_only_compatible_ids() {
    let output = Recorder::default();
    let app = Emitter::builder()
        .sink(SpanContextSink::new(output.clone()))
        .build();
    let provider = SdkTracerProvider::builder().build();
    let span = provider.tracer("app").start("job");
    let ids = span.span_context();
    let _app = Scope::bind(app);
    let empty = Context::current();
    let trace = empty.clone().with("trace_id", ids.trace_id());
    let span_only = empty.clone().with("span_id", ids.span_id());
    let pair = trace.clone().with("span_id", ids.span_id());
    let _active = opentelemetry::Context::current_with_span(span).attach();
    for fields in [empty.clone(), trace, span_only, pair.clone()] {
        let _scope = Scope::bind(fields);
        monotelemetry::event!("job.started");
        assert_eq!(output.take()[0].context, pair);
    }
    for fields in [
        empty.clone().with("trace_id", "other"),
        empty.clone().with("span_id", ""),
        pair.with("span_id", "other"),
    ] {
        let _scope = Scope::bind(fields.clone());
        monotelemetry::event!("job.started");
        assert_eq!(output.take()[0].context, fields);
    }
}

#[test]
fn incoming_and_active_ids_follow_wrapper_order() {
    let provider = SdkTracerProvider::builder().build();
    let span = provider.tracer("app").start("job");
    let local = span.span_context().trace_id().to_string();
    let id = span.span_context().span_id().to_string();
    let _active = opentelemetry::Context::current_with_span(span).attach();
    let parent = "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01";
    let plain = Recorder::default();
    let mtel = Recorder::default();
    let otel = Recorder::default();
    let app = Emitter::builder()
        .sink(plain.clone())
        .sink(TraceIdSink::new(SpanContextSink::new(mtel.clone())))
        .sink(SpanContextSink::new(TraceIdSink::new(otel.clone())))
        .build();
    let _guard = Scope::bind(app);
    monotelemetry::event!("scheduled");
    let _scope = propagation::receive(&Scope::current(), |name| {
        (name == "traceparent").then_some(parent.as_bytes())
    })
    .enter();
    monotelemetry::event!("received");
    {
        let _guard = Scope::bind(Context::current().with("span_id", "other"));
        monotelemetry::event!("conflicting");
    }
    {
        let _guard = Scope::bind(Context::current().with("span_id", &id));
        monotelemetry::event!("matching");
    }
    let _empty = Scope::bind(Context::current().with("trace_id", ""));
    monotelemetry::event!("explicit");
    let pair = (Some(local.as_str()), Some(id.as_str()));
    let explicit = (Some(""), None);
    let other = (None, Some("other"));
    let matching = (None, Some(id.as_str()));
    let missing = (None, None);
    let incoming = (Some(&parent[3..35]), None);
    for (sink, expected) in [
        (plain, [missing, missing, other, matching, explicit]),
        (mtel, [pair, incoming, other, pair, explicit]),
        (otel, [pair, pair, other, pair, explicit]),
    ] {
        let events = sink.take();
        assert_eq!(
            events
                .iter()
                .map(|e| (e.context.get("trace_id"), e.context.get("span_id")))
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn a_runtime_thread_name_does_not_disable_application_events() {
    std::thread::Builder::new()
        .name("reqwest-internal-sync-runtime".into())
        .spawn(|| {
            let exporter = InMemoryLogExporter::default();
            let provider = SdkLoggerProvider::builder()
                .with_simple_exporter(exporter.clone())
                .build();
            for builder in [
                Emitter::builder(),
                Emitter::builder().source("component", "api"),
            ] {
                let app = builder
                    .sink(OpenTelemetrySink::new(provider.clone()))
                    .build();
                monotelemetry::event!(app, "saved", level = "info", message = "done");
                monotelemetry::event!(app, "log", level = "debug", message = "working");
            }
            assert_eq!(exporter.get_emitted_logs().unwrap().len(), 4);
            provider.shutdown().unwrap();
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn nested_values_and_large_integers_preserve_their_export_types() {
    let records = capture(|ctx| {
        let _scope = ctx.enter();
        dispatch::prepare("measure").unwrap().emit(|_, _| {
            Body::from([
                ("exact", ((1u64 << 53) + 1).into()),
                ("max", i64::MAX.into()),
                ("min", i64::MIN.into()),
                ("overflow", (i64::MAX as u64 + 1).into()),
                ("float", 2.5.into()),
                ("invalid", f64::NAN.into()),
                (
                    "nested",
                    Value::Array(vec![Value::Number(1.into()), Value::String("ok".into())].into()),
                ),
            ])
        });
    });
    let body = group(&records[0], "body");
    assert_eq!(body["exact"], AnyValue::Int((1 << 53) + 1));
    assert_eq!(body["min"], AnyValue::Int(i64::MIN));
    assert_eq!(body["max"], AnyValue::Int(i64::MAX));
    assert_eq!(body["overflow"], AnyValue::from("9223372036854775808"));
    assert_eq!(body["float"], AnyValue::Double(2.5));
    assert_eq!(body["invalid"], AnyValue::from("null"));
    let AnyValue::ListAny(xs) = &body["nested"] else {
        panic!()
    };
    assert_eq!(xs[0], AnyValue::Int(1));
    assert_eq!(xs[1], AnyValue::from("ok"));
}
