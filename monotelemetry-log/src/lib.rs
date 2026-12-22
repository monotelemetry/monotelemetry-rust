use std::collections::BTreeMap;
use std::sync::Arc;

pub use log::Level;
use log::kv;
use monotelemetry::Context;
use monotelemetry::Fields;
use monotelemetry::Value;
use serde_json::Value as JsonValue;

type Filter = dyn Fn(&str, Level) -> bool + Send + Sync;

#[derive(Clone, Default)]
pub struct Translator {
    filter: Option<Arc<Filter>>,
}

impl Translator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn filter(mut self, accept: impl Fn(&str, Level) -> bool + Send + Sync + 'static) -> Self {
        self.filter = Some(Arc::new(accept));
        self
    }

    pub fn install(self) -> Result<(), log::SetLoggerError> {
        log::set_boxed_logger(Box::new(self))?;
        log::set_max_level(log::LevelFilter::Trace);
        Ok(())
    }

    fn select(&self, metadata: &log::Metadata<'_>) -> Option<Context> {
        let context = Context::current_if_enabled()?;
        let target = metadata.target();
        let level = metadata.level();
        let accepted = match &self.filter {
            Some(accept) => Context::suppress(|| accept(target, level)),
            None => matches!(level, Level::Info | Level::Warn | Level::Error),
        };
        accepted.then_some(context)
    }
}

impl log::Log for Translator {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        let Some(context) = self.select(metadata) else {
            return false;
        };
        context.prepare("log.record").is_some()
    }

    fn log(&self, record: &log::Record<'_>) {
        let Some(context) = self.select(record.metadata()) else {
            return;
        };
        let Some(pending) = context.prepare("log.record") else {
            return;
        };
        let fields = Context::suppress(|| {
            let mut entries = Entries::default();
            let _ = record.key_values().visit(&mut entries);
            entries.0
        });
        let mut body = Vec::with_capacity(fields.len() + 5);
        for (key, value) in &fields {
            let key = key.as_str();
            match key {
                "code.file.path" if record.file().is_some() => continue,
                "code.line.number" if record.line().is_some() => continue,
                _ => body.push((key, Value::from(value))),
            }
        }
        body.push(("target", Value::Str(record.target())));
        let level = match record.level() {
            Level::Error => "error",
            Level::Warn => "warn",
            Level::Info => "info",
            Level::Debug => "debug",
            Level::Trace => "trace",
        };
        body.push(("level", Value::Str(level)));
        let message;
        let value = match record.args().as_str() {
            Some(text) => Value::Str(text),
            None => {
                message = Context::suppress(|| Value::Fmt(*record.args()).to_owned_value());
                Value::from(&message)
            }
        };
        body.push(("message", value));
        if let Some(file) = record.file() {
            body.push(("code.file.path", Value::Str(file)));
        }
        if let Some(line) = record.line() {
            body.push(("code.line.number", line.into()));
        }
        pending.emit(Fields(&body));
    }

    fn flush(&self) {}
}

#[derive(Default)]
struct Entries<'a>(BTreeMap<kv::Key<'a>, JsonValue>);

impl<'a> kv::VisitSource<'a> for Entries<'a> {
    fn visit_pair(&mut self, key: kv::Key<'a>, value: kv::Value<'a>) -> Result<(), kv::Error> {
        if matches!(key.as_str(), "target" | "level" | "message") {
            return Ok(());
        }
        self.0.insert(key, Value::serde(&value).to_owned_value());
        Ok(())
    }
}
