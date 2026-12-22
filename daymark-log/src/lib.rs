use std::borrow::Cow;

use daymark::Context;
use daymark::Fields;
use daymark::Value;
pub use log::Level;
use log::kv;

#[derive(Debug, Clone)]
pub struct LogBridge {
    levels: Cow<'static, [Level]>,
}

impl Default for LogBridge {
    fn default() -> Self {
        Self::new()
    }
}

impl LogBridge {
    pub const fn new() -> Self {
        Self {
            levels: Cow::Borrowed(&[Level::Info, Level::Warn, Level::Error]),
        }
    }

    pub fn with_levels(mut self, levels: impl IntoIterator<Item = Level>) -> Self {
        self.levels = Cow::Owned(levels.into_iter().collect());
        self
    }

    pub fn install(self) -> Result<(), log::SetLoggerError> {
        log::set_boxed_logger(Box::new(self))?;
        log::set_max_level(log::LevelFilter::Trace);
        Ok(())
    }

    fn select<'a>(&self, metadata: &log::Metadata<'a>) -> Option<(Context, Cow<'a, str>)> {
        if !self.levels.contains(&metadata.level()) {
            return None;
        }
        let ctx = Context::current_if_enabled()?;
        let name = match metadata.target() {
            "" => Cow::Borrowed("log.record"),
            target if target.contains("::") => Cow::Owned(target.replace("::", ".")),
            target => Cow::Borrowed(target),
        };
        Some((ctx, name))
    }
}

impl log::Log for LogBridge {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        let Some((ctx, name)) = self.select(metadata) else {
            return false;
        };
        ctx.prepare(&name).is_some()
    }

    fn log(&self, record: &log::Record<'_>) {
        let Some((ctx, name)) = self.select(record.metadata()) else {
            return;
        };
        let Some(pending) = ctx.prepare(&name) else {
            return;
        };
        let mut entries = Entries::default();
        let _ = record.key_values().visit(&mut entries);
        let mut body: Vec<(&str, Value<'_>)> = Vec::with_capacity(entries.0.len() + 3);
        for (key, value) in &entries.0 {
            body.push((key.as_str(), Value::serde(value)));
        }
        if !body.iter().any(|(key, _)| *key == "level") {
            let level = match record.level() {
                Level::Error => "error",
                Level::Warn => "warn",
                Level::Info => "info",
                Level::Debug => "debug",
                Level::Trace => "trace",
            };
            body.push(("level", Value::Str(level)));
        }
        if !body.iter().any(|(key, _)| *key == "message") {
            body.push(("message", Value::Fmt(*record.args())));
        }
        let callsite = record.file().zip(record.line());
        let location;
        if matches!(record.level(), Level::Warn | Level::Error)
            && !body.iter().any(|(key, _)| *key == "callsite")
            && let Some((file, line)) = &callsite
        {
            location = [("file", Value::Str(file)), ("line", Value::from(*line))];
            body.push(("callsite", Value::Object(&location)));
        }
        pending.emit(Fields(&body));
    }

    fn flush(&self) {}
}

#[derive(Default)]
struct Entries<'a>(Vec<(kv::Key<'a>, kv::Value<'a>)>);

impl<'a> kv::VisitSource<'a> for Entries<'a> {
    fn visit_pair(&mut self, key: kv::Key<'a>, value: kv::Value<'a>) -> Result<(), kv::Error> {
        if let Some((_, current)) = self.0.iter_mut().find(|(k, _)| k.as_str() == key.as_str()) {
            *current = value;
        } else {
            self.0.push((key, value));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use daymark::Emitter;
    use daymark::Event;
    use daymark::MemorySink;
    use daymark::Sink;
    use log::Log as _;

    use super::*;

    struct Reentrant(MemorySink);

    impl Sink for Reentrant {
        fn emit(&self, event: &Event<'_>) {
            self.0.emit(event);
            LogBridge::new().log(&log::Record::builder().args(format_args!("nested")).build());
        }
    }

    #[test]
    fn typed_records_respect_native_severity_name_and_context() {
        let memory = MemorySink::new();
        let emitter = Emitter::builder()
            .resource("service", "api")
            .sink_if(|name| name == "db.pool", Reentrant(memory.clone()))
            .build();
        let entries = [
            ("n", kv::Value::from(7)),
            ("message", kv::Value::from("structured")),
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
            .args(format_args!("fallback"))
            .build();
        let bridge = LogBridge::new().with_levels([Level::Warn]);
        assert!(!bridge.enabled(record.metadata()));
        emitter.context().with("request_id", "req-42").run(|| {
            assert!(bridge.enabled(record.metadata()));
            bridge.log(&record);
            LogBridge::new().with_levels([Level::Error]).log(&record);
            let ignored = log::Record::builder()
                .target("db::query")
                .level(Level::Error)
                .build();
            assert!(!bridge.enabled(ignored.metadata()));
            bridge.log(&ignored);
            let info = log::Record::builder()
                .target("db::pool")
                .level(Level::Info)
                .build();
            assert!(!bridge.enabled(info.metadata()));
            bridge.log(&info);
        });
        let events = memory.take();
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(event.name, "db.pool");
        assert_eq!(event.body["level"], "warn");
        assert_eq!(event.context.get("request_id"), Some("req-42"));
        assert_eq!(event.resource.get("service"), Some("api"));
        assert_eq!(event.body["n"], 42);
        assert_eq!(event.body["message"], "structured");
        assert_eq!(event.body["ok"], false);
        assert_eq!(event.body["details"][1], 3);
        assert_eq!(event.body["callsite"]["file"], "pool.rs");
        assert_eq!(event.body["callsite"]["line"], 7);
    }

    #[test]
    fn only_selected_source_levels_are_forwarded() {
        let memory = MemorySink::new();
        let bridge = LogBridge::new().with_levels([Level::Trace, Level::Warn]);
        Emitter::builder()
            .sink(memory.clone())
            .build()
            .context()
            .run(|| {
                for level in [
                    Level::Error,
                    Level::Warn,
                    Level::Info,
                    Level::Debug,
                    Level::Trace,
                ] {
                    bridge.log(&log::Record::builder().level(level).build());
                }
                daymark::event!("order.paid");
            });
        let events = memory.take();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].body["level"], "warn");
        assert_eq!(events[1].body["level"], "trace");
        assert!(!events[2].body.contains_key("level"));
    }

    #[test]
    fn native_trace_and_user_level_are_preserved() {
        let memory = MemorySink::new();
        let bridge = LogBridge::new().with_levels([
            Level::Trace,
            Level::Debug,
            Level::Info,
            Level::Warn,
            Level::Error,
        ]);
        Emitter::builder()
            .sink(memory.clone())
            .build()
            .context()
            .run(|| {
                for level in [
                    Level::Error,
                    Level::Warn,
                    Level::Info,
                    Level::Debug,
                    Level::Trace,
                ] {
                    bridge.log(&log::Record::builder().level(level).build());
                }
                let entries = [("level", kv::Value::from(42))];
                bridge.log(
                    &log::Record::builder()
                        .level(Level::Warn)
                        .key_values(&entries)
                        .build(),
                );
                bridge
                    .with_levels([Level::Debug])
                    .log(&log::Record::builder().level(Level::Trace).build());
            });
        let events = memory.take();
        assert_eq!(events.len(), 6);
        for (event, expected) in events
            .iter()
            .zip(["error", "warn", "info", "debug", "trace"])
        {
            assert_eq!(event.body["level"], expected);
        }
        assert_eq!(events[5].body["level"], 42);
    }
}
