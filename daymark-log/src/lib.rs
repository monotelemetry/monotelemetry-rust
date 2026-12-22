use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use daymark::Context;
use daymark::Fields;
use daymark::Value;
pub use log::Level;
use log::kv;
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

    fn select<'a>(&self, metadata: &log::Metadata<'a>) -> Option<(Context, Cow<'a, str>)> {
        let context = Context::current_if_enabled()?;
        let target = metadata.target();
        let level = metadata.level();
        let accepted = match &self.filter {
            Some(accept) => Context::suppress(|| accept(target, level)),
            None => matches!(level, Level::Info | Level::Warn | Level::Error),
        };
        if !accepted {
            return None;
        }
        let name = match target {
            "" => Cow::Borrowed("log.record"),
            target if target.contains("::") => Cow::Owned(target.replace("::", ".")),
            target => Cow::Borrowed(target),
        };
        Some((context, name))
    }
}

impl log::Log for Translator {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        let Some((context, name)) = self.select(metadata) else {
            return false;
        };
        context.prepare(&name).is_some()
    }

    fn log(&self, record: &log::Record<'_>) {
        let Some((context, name)) = self.select(record.metadata()) else {
            return;
        };
        let Some(pending) = context.prepare(&name) else {
            return;
        };
        let fields = Context::suppress(|| {
            let mut entries = Entries::default();
            let _ = record.key_values().visit(&mut entries);
            entries.0
        });
        let mut body = Vec::with_capacity(fields.len() + 3);
        for (key, value) in &fields {
            body.push((key.as_str(), Value::from(value)));
        }
        if !fields.contains_key("level") {
            let level = match record.level() {
                Level::Error => "error",
                Level::Warn => "warn",
                Level::Info => "info",
                Level::Debug => "debug",
                Level::Trace => "trace",
            };
            body.push(("level", Value::Str(level)));
        }
        let message;
        if !fields.contains_key("message") {
            let value = match record.args().as_str() {
                Some(text) => Value::Str(text),
                None => {
                    message = Context::suppress(|| Value::Fmt(*record.args()).to_owned_value());
                    Value::from(&message)
                }
            };
            body.push(("message", value));
        }
        let location;
        if let Some((file, line)) = record.file().zip(record.line())
            && !fields.contains_key("callsite")
        {
            location = [("file", Value::Str(file)), ("line", line.into())];
            body.push(("callsite", Value::Object(&location)));
        }
        pending.emit(Fields(&body));
    }

    fn flush(&self) {}
}

#[derive(Default)]
struct Entries<'a>(BTreeMap<kv::Key<'a>, JsonValue>);

impl<'a> kv::VisitSource<'a> for Entries<'a> {
    fn visit_pair(&mut self, key: kv::Key<'a>, value: kv::Value<'a>) -> Result<(), kv::Error> {
        self.0.insert(key, Value::serde(&value).to_owned_value());
        Ok(())
    }
}
