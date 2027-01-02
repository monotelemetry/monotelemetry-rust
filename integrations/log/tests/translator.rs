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

use std::borrow::Cow;

use log::Level;
use log::Log as _;
use log::kv;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry::sink::FilterSink;
use monotelemetry_log::Translator;
use monotelemetry_test::Recorder;

struct Reentrant(Recorder);

impl Sink for Reentrant {
    fn emit(&self, event: Event) {
        self.0.emit(event);
        log::warn!(target: "db::pool", "nested");
    }
}

#[test]
fn typed_records_respect_native_severity_name_and_context() {
    let memory = Recorder::default();
    let emitter = Emitter::builder()
        .source("service", "api")
        .sink(FilterSink::by_name(Reentrant(memory.clone()), |name| {
            name == "log"
        }))
        .build();
    let error = std::io::Error::other("offline");
    let entries = [
        ("reason", kv::Value::from_dyn_error(&error)),
        ("n", kv::Value::from(7)),
        ("message", kv::Value::from("structured")),
        ("code.file.path", kv::Value::from("shadowed.rs")),
        ("code.line.number", kv::Value::from(90)),
        ("n", kv::Value::from(42)),
        ("ok", kv::Value::from(false)),
        ("details", kv::Value::from_serde(&[2, 3])),
    ];
    let record = log::Record::builder()
        .level(Level::Warn)
        .target("db::pool")
        .file(Some("pool.rs"))
        .line(Some(7))
        .key_values(&entries)
        .args(format_args!("query failed"))
        .build();
    monotelemetry_log::install().unwrap();
    let translator = log::logger();
    assert!(!translator.enabled(record.metadata()));
    {
        let _emitter = Scope::bind(emitter);
        let _scope = Scope::bind(Context::current().with("request_id", "req-42"));
        assert!(translator.enabled(record.metadata()));
        translator.log(&record);
        assert!(log::log_enabled!(target: "db::query", Level::Trace));
        let key = String::from("table");
        log::trace!(target: "db::query", rows = 7, (key.as_str()) = "orders"; "executing");
    }
    let [event, query]: [Event; 2] = memory.take().try_into().unwrap();
    assert_eq!(query.source.get("component").unwrap(), "db::query");
    assert_eq!(query.body.get("level").unwrap(), "trace");
    assert_eq!(query.body.get("table").unwrap(), "orders");
    assert!(
        query
            .body
            .into_iter()
            .any(|(key, value)| matches!(key, Cow::Borrowed("rows")) && value == 7)
    );
    assert_eq!(event.name, "log");
    assert_eq!(event.source.get("component").unwrap(), "db::pool");
    assert_eq!(event.body.get("level").unwrap(), "warn");
    assert_eq!(event.context.get("request_id"), Some("req-42"));
    assert_eq!(event.source.get("service").unwrap(), "api");
    assert_eq!(event.body.get("n").unwrap(), 42);
    assert_eq!(event.body.get("reason").unwrap(), "offline");
    assert!(!event.source.contains_key("error_field"));
    assert_eq!(event.body.get("message").unwrap(), "structured");
    assert_eq!(event.body.get("ok").unwrap(), false);
    assert_eq!(event.body.get("details").unwrap()[1], 3);
    assert_eq!(event.source.get("code_location").unwrap(), "pool.rs:7");
    assert!(!event.body.contains_key("target"));
    assert_eq!(event.body.get("code.file.path").unwrap(), "shadowed.rs");
    assert_eq!(event.body.get("code.line.number").unwrap(), 90);
    assert!(!event.body.contains_key("callsite"));
}

#[test]
fn file_and_line_are_independent() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let translator = Translator::default();
    {
        let _emitter = Scope::bind(emitter);
        translator.log(&log::Record::builder().file(Some("pool.rs")).build());
        translator.log(&log::Record::builder().line(Some(7)).build());
        let fields = [("code.file.path", kv::Value::from("driver.rs"))];
        translator.log(&log::Record::builder().key_values(&fields).build());
        translator.log(
            &log::Record::builder()
                .module_path(Some("worker::pool"))
                .build(),
        );
    }
    let events = memory.take();
    assert_eq!(events[0].source.get("code_location").unwrap(), "pool.rs");
    assert_eq!(events[1].source.get("code_location").unwrap(), ":7");
    assert!(!events[2].source.contains_key("code_location"));
    assert!(!events[2].source.contains_key("component"));
    assert_eq!(events[3].source.get("component").unwrap(), "worker::pool");
    assert_eq!(events[2].body.get("code.file.path").unwrap(), "driver.rs");
}

#[test]
fn all_levels_reach_sinks_and_preserve_conflicting_fields() {
    let memory = Recorder::default();
    let selected = Recorder::default();
    let translator = Translator::default();
    {
        let emitter = Emitter::builder()
            .sink(FilterSink::by_event(selected.clone(), |event| {
                matches!(
                    event.body.get("level").and_then(|v| v.as_str()),
                    Some("trace" | "warn")
                )
            }))
            .sink(memory.clone())
            .build();
        let _emitter = Scope::bind(emitter);
        let entries = [("level", kv::Value::from(42))];
        for level in [
            Level::Error,
            Level::Warn,
            Level::Info,
            Level::Debug,
            Level::Trace,
        ] {
            translator.log(&log::Record::builder().level(level).build());
        }
        translator.log(
            &log::Record::builder()
                .level(Level::Warn)
                .key_values(&entries)
                .build(),
        );
        monotelemetry::event!("order.paid");
    }
    let events = memory.take();
    assert_eq!(events.len(), 7);
    for (event, expected) in events
        .iter()
        .zip(["error", "warn", "info", "debug", "trace"])
    {
        assert_eq!(event.body.get("level").unwrap(), expected);
    }
    assert_eq!(events[5].body.get("level").unwrap(), 42);
    assert!(!events[6].body.contains_key("level"));
    assert_eq!(selected.take(), [events[1].clone(), events[4].clone()]);
}

#[test]
fn filtering_and_formatting_cannot_emit_additional_events() {
    use std::cell::Cell;
    use std::fmt;

    struct Probe(Cell<usize>);

    impl fmt::Display for Probe {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.0.set(self.0.get() + 1);
            monotelemetry::event!("formatting");
            f.write_str("ready")
        }
    }

    let probe = Probe(Cell::new(0));
    let memory = Recorder::default();
    let translator = Translator::default();
    let entries = [("status", kv::Value::from_display(&probe))];
    let args = format_args!("pool {probe}");
    let record = log::Record::builder()
        .level(Level::Info)
        .target("db::pool")
        .key_values(&entries)
        .args(args)
        .build();
    let named = Emitter::builder()
        .sink(FilterSink::by_name(memory.clone(), |name| name == "done"))
        .build();
    {
        let _emitter = Scope::bind(named);
        assert!(!translator.enabled(record.metadata()));
        translator.log(&record);
    }
    assert_eq!(probe.0.get(), 0);

    let emitter = Emitter::builder()
        .sink(FilterSink::by_event(memory.clone(), |event| {
            monotelemetry::event!("filtering");
            event.source.get("component").is_none_or(|v| v != "ignored")
        }))
        .build();
    {
        let _emitter = Scope::bind(emitter);
        let ignored = record.to_builder().target("ignored").build();
        assert!(translator.enabled(ignored.metadata()));
        translator.log(&ignored);
        assert_eq!(probe.0.get(), 2);
        translator.log(&record);
        monotelemetry::event!("done");
    }
    let events = memory.take();
    assert_eq!(events.len(), 2);
    assert_eq!(probe.0.get(), 4);
    assert_eq!(events[0].name, "log");
    assert_eq!(events[0].source.get("component").unwrap(), "db::pool");
    assert_eq!(events[0].body.get("message").unwrap(), "pool ready");
    assert_eq!(events[0].body.get("status").unwrap(), "ready");
    assert_eq!(events[1].name, "done");
}

#[test]
fn explicit_empty_values_block_log_defaults() {
    let memory = Recorder::default();
    let app = Emitter::builder().sink(memory.clone()).build();
    let _guard = Scope::bind(app);
    for (level, message) in [
        (kv::Value::null(), kv::Value::from(false)),
        (kv::Value::from(0), kv::Value::from("")),
    ] {
        Translator::default().log(
            &log::Record::builder()
                .level(Level::Warn)
                .args(format_args!("retry"))
                .key_values(&[("level", level), ("message", message)])
                .build(),
        );
    }
    let [first, second]: [Event; 2] = memory.take().try_into().unwrap();
    assert_eq!(first.body.len(), 2);
    assert_eq!(
        first.body.get("level").unwrap(),
        &monotelemetry::event::Value::Null
    );
    assert_eq!(first.body.get("message").unwrap(), false);
    assert_eq!(second.body.len(), 2);
    assert_eq!(second.body.get("level").unwrap(), 0);
    assert_eq!(second.body.get("message").unwrap(), "");
}

#[test]
fn failing_formatter_preserves_structured_message() {
    struct Broken;

    impl std::fmt::Display for Broken {
        fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            Err(std::fmt::Error)
        }
    }

    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let _guard = Scope::bind(emitter);
    let fields = [
        ("message", kv::Value::from(42)),
        ("level", kv::Value::from("custom")),
    ];
    Translator::default().log(
        &log::Record::builder()
            .args(format_args!("{Broken}"))
            .key_values(&fields)
            .build(),
    );
    let events = memory.take();
    assert_eq!(events[0].body.get("message").unwrap(), 42);
    assert_eq!(events[0].body.get("level").unwrap(), "custom");
}
