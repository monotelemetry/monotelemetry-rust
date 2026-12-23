use log::Log as _;
use log::kv;
use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::MemorySink;
use monotelemetry::Sink;
use monotelemetry_log::Level;
use monotelemetry_log::Translator;

struct Reentrant(MemorySink);

impl Sink for Reentrant {
    fn emit(&self, event: &Event<'_>) {
        self.0.emit(event);
        log::warn!(target: "db::pool", "nested");
    }
}

#[test]
fn typed_records_respect_native_severity_name_and_context() {
    let memory = MemorySink::new();
    let emitter = Emitter::builder()
        .resource("service", "api")
        .sink(Reentrant(memory.clone()).filter(|name| name == "log.record"))
        .build();
    let entries = [
        ("n", kv::Value::from(7)),
        ("message", kv::Value::from("structured")),
        ("code.file.path", kv::Value::from("shadowed.rs")),
        ("code.line.number", kv::Value::from(90)),
        ("n", kv::Value::from(42)),
        ("ok", kv::Value::from(false)),
        ("details", kv::Value::from_serde(&[2, 3])),
    ];
    let record = log::Record::builder()
        .level(log::Level::Warn)
        .target("db::pool")
        .file(Some("pool.rs"))
        .line(Some(7))
        .key_values(&entries)
        .args(format_args!("query failed"))
        .build();
    Translator::new()
        .filter(|target, level| target == "db::pool" && level == Level::Warn)
        .install()
        .unwrap();
    let translator = log::logger();
    assert!(!translator.enabled(record.metadata()));
    emitter.scope().with("request_id", "req-42").run(|| {
        assert!(translator.enabled(record.metadata()));
        translator.log(&record);
        let ignored = log::Record::builder()
            .target("db::query")
            .level(Level::Warn)
            .build();
        assert!(!translator.enabled(ignored.metadata()));
        translator.log(&ignored);
        assert!(!log::log_enabled!(target: "db::pool", Level::Info));
        log::info!(target: "db::pool", "ignored");
    });
    let events = memory.take();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.name, "log.record");
    assert_eq!(event.resource.get("source"), Some("db::pool"));
    assert_eq!(event.body["level"], "warn");
    assert_eq!(event.context.get("request_id"), Some("req-42"));
    assert_eq!(event.resource.get("service"), Some("api"));
    assert_eq!(event.body["n"], 42);
    assert_eq!(event.body["message"], "query failed");
    assert_eq!(event.body["ok"], false);
    assert_eq!(event.body["details"][1], 3);
    assert_eq!(event.resource.get("location"), Some("pool.rs:7"));
    assert!(!event.body.contains_key("target"));
    assert_eq!(event.body["code.file.path"], "shadowed.rs");
    assert_eq!(event.body["code.line.number"], 90);
    assert!(!event.body.contains_key("callsite"));
}

#[test]
fn file_and_line_are_independent() {
    let memory = MemorySink::new();
    let ctx = Emitter::builder().sink(memory.clone()).build().scope();
    let translator = Translator::new();
    ctx.run(|| {
        translator.log(&log::Record::builder().file(Some("pool.rs")).build());
        translator.log(&log::Record::builder().line(Some(7)).build());
        let fields = [("code.file.path", kv::Value::from("driver.rs"))];
        translator.log(&log::Record::builder().key_values(&fields).build());
        translator.log(
            &log::Record::builder()
                .module_path(Some("worker::pool"))
                .build(),
        );
    });
    let events = memory.take();
    assert_eq!(events[0].resource.get("location"), Some("pool.rs"));
    assert_eq!(events[1].resource.get("location"), Some(":7"));
    assert!(events[2].resource.is_empty());
    assert_eq!(events[3].resource.get("source"), Some("worker::pool"));
    assert_eq!(events[2].body["code.file.path"], "driver.rs");
}

#[test]
fn only_selected_source_levels_are_forwarded() {
    let memory = MemorySink::new();
    let translator =
        Translator::new().filter(|_, level| matches!(level, Level::Trace | Level::Warn));
    Emitter::builder()
        .sink(memory.clone())
        .build()
        .scope()
        .run(|| {
            for level in [
                Level::Error,
                Level::Warn,
                Level::Info,
                Level::Debug,
                Level::Trace,
            ] {
                translator.log(&log::Record::builder().level(level).build());
            }
            monotelemetry::event!("order.paid");
        });
    let events = memory.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].body["level"], "warn");
    assert_eq!(events[1].body["level"], "trace");
    assert!(!events[2].body.contains_key("level"));
}

#[test]
fn source_levels_override_conflicting_fields() {
    let memory = MemorySink::new();
    let translator = Translator::new().filter(|_, _| true);
    Emitter::builder()
        .sink(memory.clone())
        .build()
        .scope()
        .run(|| {
            for level in [
                Level::Error,
                Level::Warn,
                Level::Info,
                Level::Debug,
                Level::Trace,
            ] {
                translator.log(&log::Record::builder().level(level).build());
            }
            let entries = [("level", kv::Value::from(42))];
            translator.log(
                &log::Record::builder()
                    .level(Level::Warn)
                    .key_values(&entries)
                    .build(),
            );
        });
    let events = memory.take();
    assert_eq!(events.len(), 6);
    for (event, expected) in events
        .iter()
        .zip(["error", "warn", "info", "debug", "trace"])
    {
        assert_eq!(event.body["level"], expected);
    }
    assert_eq!(events[5].body["level"], "warn");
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
    let memory = MemorySink::new();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let translator = Translator::new().filter(|target, _| {
        monotelemetry::event!("filtering");
        target == "db::pool"
    });
    emitter.scope().run(|| {
        let entries = [("status", kv::Value::from_display(&probe))];
        for target in ["ignored", "db::pool"] {
            translator.log(
                &log::Record::builder()
                    .level(Level::Info)
                    .target(target)
                    .key_values(&entries)
                    .args(format_args!("pool {probe}"))
                    .build(),
            );
        }
        monotelemetry::event!("done");
    });
    let events = memory.take();
    assert_eq!(events.len(), 2);
    assert_eq!(probe.0.get(), 2);
    assert_eq!(events[0].name, "log.record");
    assert_eq!(events[0].resource.get("source"), Some("db::pool"));
    assert_eq!(events[0].body["message"], "pool ready");
    assert_eq!(events[0].body["status"], "ready");
    assert_eq!(events[1].name, "done");
}
