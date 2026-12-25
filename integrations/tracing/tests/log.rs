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

use log::Log as _;
use monotelemetry::Emitter;
use monotelemetry::FilterSink;
use monotelemetry::MemorySink;
use monotelemetry::NameFilterSink;
use monotelemetry_tracing::Translator;
use tracing::Level;
use tracing_log::LogTracer;
use tracing_subscriber::layer::SubscriberExt as _;

#[test]
fn log_records_have_the_same_name_and_fields_through_either_route() {
    let memory = MemorySink::new();
    let emitter = Emitter::builder()
        .sink(NameFilterSink::new(memory.clone(), |name| name == "log"))
        .build();
    let subscriber = tracing_subscriber::registry().with(Translator::new().layer());
    let direct = monotelemetry_log::Translator::new();
    let forwarded = LogTracer::new();
    let record = log::Record::builder()
        .level(log::Level::Warn)
        .target("sqlx::pool")
        .module_path(Some("sqlx::pool::acquire"))
        .file(Some("pool.rs"))
        .line(Some(27))
        .args(format_args!("connection lost"))
        .build();
    tracing::subscriber::with_default(subscriber, || {
        emitter.scope().with("request", "req-1").run(|| {
            direct.log(&record);
            assert!(forwarded.enabled(record.metadata()));
            forwarded.log(&record);
            let other = log::Record::builder()
                .level(log::Level::Trace)
                .target("http")
                .build();
            assert!(forwarded.enabled(other.metadata()));
            forwarded.log(&other);
        });
    });
    let events = memory.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[2].source["component"], "http");
    assert_eq!(events[2].body["level"], "trace");
    assert_eq!(events[0].name, "log");
    assert_eq!(events[0].source["component"], "sqlx::pool");
    assert_eq!(events[1].name, events[0].name);
    assert_eq!(events[1].context.get("request"), Some("req-1"));
    assert_eq!(events[1].body, events[0].body);
    assert_eq!(events[1].body["message"], "connection lost");
    assert_eq!(events[1].source, events[0].source);
    assert_eq!(events[1].source["location"], "pool.rs:27");
}

#[test]
fn source_and_body_fields_are_independent_across_translators() {
    let memory = MemorySink::new();
    let ctx = Emitter::builder().sink(memory.clone()).build().scope();
    let subscriber = tracing_subscriber::registry().with(Translator::new().layer());
    tracing::subscriber::with_default(subscriber, || {
        ctx.run(|| {
            tracing::info!(
                target: "db::pool",
                target = "orders",
                source = "customer",
                component = "cart",
                location = "east",
                level = 42,
                message = "shadowed",
                "code.file.path" = "shadowed.rs",
                "code.line.number" = 0,
                fields = 7,
                rows = 12,
                callsite = "orders",
                "read {}", 12
            );
            let fields = [
                ("target", log::kv::Value::from("orders")),
                ("source", log::kv::Value::from("customer")),
                ("component", log::kv::Value::from("cart")),
                ("location", log::kv::Value::from("east")),
                ("level", log::kv::Value::from(42)),
                ("message", log::kv::Value::from("shadowed")),
                ("fields", log::kv::Value::from(7)),
                ("rows", log::kv::Value::from(12)),
                ("callsite", log::kv::Value::from("orders")),
            ];
            monotelemetry_log::Translator::new().log(
                &log::Record::builder()
                    .level(log::Level::Info)
                    .target("db::pool")
                    .args(format_args!("read 12"))
                    .key_values(&fields)
                    .build(),
            );
        });
    });
    let events = memory.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].body["code.file.path"], "shadowed.rs");
    assert_eq!(events[0].body["code.line.number"], 0);
    assert!(
        events[0]
            .source
            .get("location")
            .and_then(|v| v.as_str())
            .unwrap()
            .starts_with(concat!(file!(), ":"))
    );
    for event in events {
        assert_eq!(event.name, "log");
        assert_eq!(event.source["component"], "db::pool");
        assert_eq!(event.body["target"], "orders");
        assert_eq!(event.body["source"], "customer");
        assert_eq!(event.body["component"], "cart");
        assert_eq!(event.body["location"], "east");
        assert_eq!(event.body["level"], "info");
        assert_eq!(event.body["message"], "read 12");
        assert_eq!(event.body["extra"]["level"], 42);
        assert_eq!(event.body["extra"]["message"], "shadowed");
        assert_eq!(event.body["fields"], 7);
        assert_eq!(event.body["rows"], 12);
        assert_eq!(event.body["callsite"], "orders");
    }
}

#[test]
fn probes_and_sink_order_do_not_change_event_filtering() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    let translator = monotelemetry_log::Translator::new();
    let subscriber = tracing_subscriber::registry().with(Translator::new().layer());
    tracing::subscriber::with_default(subscriber, || {
        for first in [true, false] {
            let kept = MemorySink::new();
            let all = MemorySink::new();
            let index = AtomicUsize::new(0);
            let sampled = FilterSink::new(
                NameFilterSink::new(kept.clone(), |name| name == "log"),
                move |_| index.fetch_add(1, Ordering::Relaxed).is_multiple_of(2),
            );
            let builder = Emitter::builder();
            let emitter = if first {
                builder.sink(sampled).sink(all.clone())
            } else {
                builder.sink(all.clone()).sink(sampled)
            }
            .build();
            emitter.scope().run(|| {
                for _ in 0..10 {
                    monotelemetry::event!("log");
                }
                let record = log::Record::builder()
                    .level(log::Level::Warn)
                    .target("db")
                    .build();
                for _ in 0..10 {
                    assert!(translator.enabled(record.metadata()));
                    translator.log(&record);
                }
                for _ in 0..10 {
                    assert!(tracing::event_enabled!(target: "db", Level::WARN));
                    tracing::warn!(target: "db", "warning");
                }
            });
            let all = all.take();
            assert_eq!(all.len(), 30);
            assert_eq!(kept.take(), all.into_iter().step_by(2).collect::<Vec<_>>());
        }
    });
}

#[test]
fn a_custom_sink_reads_the_same_scalar_types_from_all_three_sources() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    struct Check(Arc<AtomicUsize>);

    impl monotelemetry::Sink for Check {
        fn emit(&self, event: &monotelemetry::Event<'_>) {
            assert_eq!(event.name, "log");
            let component = if self.0.load(Ordering::Relaxed) == 0 {
                module_path!()
            } else {
                "db::query"
            };
            assert_eq!(
                event.source.get("component").unwrap().as_str(),
                Some(component)
            );
            assert!(event.body.get("target").is_none());
            assert_eq!(event.body.get("rows").unwrap().as_u64(), Some(7));
            assert_eq!(event.body.get("cached").unwrap().as_bool(), Some(true));
            assert_eq!(event.body.get("cost").unwrap().as_f64(), Some(0.125));
            assert_eq!(event.body.get("status").unwrap().as_str(), Some("ok"));
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let count = Arc::new(AtomicUsize::new(0));
    let emitter = Emitter::builder().sink(Check(count.clone())).build();
    let subscriber = tracing_subscriber::registry().with(Translator::new().layer());
    tracing::subscriber::with_default(subscriber, || {
        emitter.scope().run(|| {
            monotelemetry::event!("log", rows = 7u64, cached = true, cost = 0.125, status = "ok");
            tracing::info!(target: "db::query", rows = 7u64, cached = true, cost = 0.125, status = "ok");
            let entries = [
                ("rows", log::kv::Value::from(7u64)),
                ("cached", log::kv::Value::from(true)),
                ("cost", log::kv::Value::from(0.125)),
                ("status", log::kv::Value::from("ok")),
            ];
            monotelemetry_log::Translator::new().log(
                &log::Record::builder()
                    .level(log::Level::Info)
                    .target("db::query")
                    .key_values(&entries)
                    .build(),
            );
        });
    });
    assert_eq!(count.load(Ordering::Relaxed), 3);
}
