use std::collections::HashMap;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Fields;
use monotelemetry::Value;
use monotelemetry_otel::OtelSink;
use opentelemetry::InstrumentationScope;
use opentelemetry::Key;
use opentelemetry::SpanId;
use opentelemetry::logs::AnyValue;
use opentelemetry::logs::Severity;
use opentelemetry::trace::Span as _;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry::trace::Tracer as _;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::logs::InMemoryLogExporter;
use opentelemetry_sdk::logs::SdkLogRecord;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::trace::SdkTracerProvider;

fn capture(emit: impl FnOnce(&Context)) -> Vec<SdkLogRecord> {
    let exporter = InMemoryLogExporter::default();
    let provider = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let scope = InstrumentationScope::builder("shop").build();
    let emitter = Emitter::builder()
        .sink(OtelSink::new(scope, provider))
        .build();
    emit(&emitter.context());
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

#[test]
fn application_controls_a_shared_provider_across_scopes() {
    let exporter = InMemoryLogExporter::default();
    let shop = Emitter::builder()
        .resource("service", "checkout")
        .resource("env", "prod");
    let provider = SdkLoggerProvider::builder()
        .with_batch_exporter(exporter.clone())
        .with_resource(monotelemetry_otel::resource(shop.resources()))
        .build();
    let app = InstrumentationScope::builder("app")
        .with_version("1.0")
        .build();
    let audit = InstrumentationScope::builder("audit").build();
    let shop = shop
        .sink(OtelSink::new(app.clone(), provider.clone()))
        .build();
    shop.context()
        .run(|| monotelemetry::event!("checkout.finished"));
    drop(shop);
    let emitter = Emitter::builder()
        .sink(OtelSink::new(audit.clone(), provider.clone()))
        .build();
    emitter
        .context()
        .run(|| monotelemetry::event!("audit.append"));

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
    }
    provider.shutdown().unwrap();
    assert!(exporter.is_shutdown_called());
}

#[test]
fn typed_fields_and_trace_context_reach_the_exporter_without_duplicate_keys() {
    let records = capture(|ctx| {
        ctx.with("tenant", "outside")
            .with("trace_id", "11".repeat(16))
            .with("span_id", "22".repeat(8))
            .with("trace_flags", "01")
            .with("code.file.path", "shadowed")
            .run(|| {
                monotelemetry::event!(
                    "checkout.finished",
                    message = "processed 2",
                    tenant = "inside",
                    "code.file.path" = "a.rs",
                    "code.line.number" = 4,
                    parent_id = "parent",
                    detail = { code: 200, buckets: [-7, 0, 128, 300] }
                );
                monotelemetry::event!(
                    "checkout.slow",
                    level = "warn",
                    tenant = "inside",
                    "code.file.path" = "a.rs",
                    "code.line.number" = 4,
                    parent_id = "parent",
                    detail = serde_json::json!({"code": 200, "buckets": [-7, 0, 128, 300]})
                );
            });
    });
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].body(), Some(&AnyValue::from("processed 2")));
    assert_eq!(records[0].severity_number(), None);
    assert_eq!(records[1].severity_number(), Some(Severity::Warn));
    assert_eq!(records[1].severity_text(), Some("WARN"));
    let buckets = [-7, 0, 128, 300].into_iter().collect::<AnyValue>();
    let detail = [("code", 200.into()), ("buckets", buckets)]
        .into_iter()
        .collect::<AnyValue>();
    for record in records {
        let trace = record.trace_context().unwrap();
        assert_eq!(trace.trace_id.to_bytes(), [0x11; 16]);
        assert_eq!(trace.span_id, SpanId::INVALID);
        assert!(trace.trace_flags.unwrap().is_sampled());
        let attrs = attributes(&record);
        assert_eq!(attrs.len(), 6);
        assert_eq!(attrs["span_id"], &AnyValue::from("22".repeat(8)));
        assert_eq!(attrs["parent_id"], &AnyValue::from("parent"));
        assert_eq!(attrs["tenant"], &AnyValue::from("inside"));
        assert_eq!(attrs["code.file.path"], &AnyValue::from("a.rs"));
        assert_eq!(attrs["code.line.number"], &AnyValue::Int(4));
        assert_eq!(attrs["detail"], &detail);
    }
}

#[test]
fn only_an_active_span_from_the_same_trace_is_linked() {
    let provider = SdkTracerProvider::builder().build();
    let span = provider.tracer("app").start("request");
    let active = span.span_context().clone();
    let _guard = opentelemetry::Context::current_with_span(span).attach();
    let records = capture(|ctx| {
        ctx.run(|| monotelemetry::event!("auto"));
        ctx.with("trace_id", active.trace_id()).run(|| {
            monotelemetry::event!("matching", span_id = "aaaaaaaaaaaaaaaa");
        });
        ctx.with("trace_id", "11".repeat(16))
            .run(|| monotelemetry::event!("different"));
    });
    assert_eq!(records.len(), 3);
    for record in &records[..2] {
        let trace = record.trace_context().unwrap();
        assert_eq!(trace.trace_id, active.trace_id());
        assert_eq!(trace.span_id, active.span_id());
        assert_eq!(trace.trace_flags, Some(active.trace_flags()));
    }
    assert_eq!(
        attributes(&records[1])["span_id"],
        &AnyValue::from("aaaaaaaaaaaaaaaa")
    );
    let trace = records[2].trace_context().unwrap();
    assert_eq!(trace.trace_id.to_bytes(), [0x11; 16]);
    assert_eq!(trace.span_id, SpanId::INVALID);
}

#[test]
fn levels_are_optional_and_only_conventional_strings_set_severity() {
    let records = capture(|ctx| {
        ctx.run(|| {
            for level in ["trace", "debug", "info", "warn", "error", "audit"] {
                monotelemetry::event!("request", level);
            }
            monotelemetry::event!("request", level = 42);
            monotelemetry::event!("request");
        });
    });
    assert_eq!(records.len(), 8);
    for (record, level) in records.iter().zip([
        Severity::Trace,
        Severity::Debug,
        Severity::Info,
        Severity::Warn,
        Severity::Error,
    ]) {
        assert_eq!(record.severity_number(), Some(level));
        assert_eq!(record.severity_text(), Some(level.name()));
        assert!(attributes(record).is_empty());
    }
    for record in &records[5..] {
        assert_eq!(record.severity_number(), None);
        assert_eq!(record.severity_text(), None);
    }
    assert_eq!(attributes(&records[5])["level"], &AnyValue::from("audit"));
    assert_eq!(attributes(&records[6])["level"], &AnyValue::Int(42));
    assert!(attributes(&records[7]).is_empty());
}

#[test]
fn direct_emission_uses_the_native_name_and_preserves_invalid_ids_and_large_integers() {
    let records = capture(|ctx| {
        ctx.with("trace_id", "00".repeat(16))
            .with("span_id", "22".repeat(8))
            .with("trace_flags", "01")
            .emit(
                "db.pool",
                Fields(&[("total", Value::Uint(u64::MAX)), ("missing", Value::Null)]),
            );
        ctx.run(|| monotelemetry::event!("db.pool"));
    });
    assert_eq!(records.len(), 2);
    for record in &records {
        assert_eq!(record.event_name(), Some("db.pool"));
        assert!(!attributes(record).contains_key("event.name"));
    }
    assert!(records[0].trace_context().is_none());
    let attrs = attributes(&records[0]);
    assert_eq!(attrs["trace_id"], &AnyValue::from("00".repeat(16)));
    assert_eq!(attrs["span_id"], &AnyValue::from("22".repeat(8)));
    assert_eq!(attrs["trace_flags"], &AnyValue::from("01"));
    assert_eq!(attrs["total"], &AnyValue::from(u64::MAX.to_string()));
    assert_eq!(attrs["missing"], &AnyValue::from("null"));
}

#[test]
fn name_and_callsite_attributes_are_exported_verbatim() {
    let records = capture(|ctx| {
        let callsite = [("file", "db.rs".into()), ("line", 10.into())];
        ctx.with("monotelemetry.event.name", "context").emit(
            "db.pool",
            Fields(&[
                ("event.name", "query".into()),
                ("callsite", Value::Object(&callsite)),
            ]),
        );
    });
    assert_eq!(records[0].event_name(), Some("db.pool"));
    let attrs = attributes(&records[0]);
    assert_eq!(attrs["event.name"], &AnyValue::from("query"));
    assert_eq!(
        attrs["monotelemetry.event.name"],
        &AnyValue::from("context")
    );
    assert!(matches!(attrs["callsite"], AnyValue::Map(_)));
    assert!(!attrs.contains_key("code.file.path"));
    assert!(!attrs.contains_key("code.line.number"));
}
