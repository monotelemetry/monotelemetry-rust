use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use daymark::Context;
use daymark::EventName;
use daymark::Fields;
use daymark::Value;
use serde_json::Value as JsonValue;
use tracing_core::Dispatch;
pub use tracing_core::Level;
use tracing_core::Metadata;
use tracing_core::Subscriber;
use tracing_core::dispatcher::SetGlobalDefaultError;
use tracing_core::field::Field;
use tracing_core::field::Visit;
use tracing_core::span;
use tracing_log::AsLog as _;
use tracing_log::AsTrace as _;
use tracing_log::NormalizeEvent as _;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::dynamic_filter_fn;
use tracing_subscriber::layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;

type Filter = dyn Fn(&str, Level) -> bool + Send + Sync;

#[derive(Clone, Default)]
pub struct Translator {
    filter: Option<Arc<Filter>>,
    span_fields: bool,
}

impl Translator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn filter(mut self, accept: impl Fn(&str, Level) -> bool + Send + Sync + 'static) -> Self {
        self.filter = Some(Arc::new(accept));
        self
    }

    pub fn with_span_fields(mut self) -> Self {
        self.span_fields = true;
        self
    }

    pub fn layer<S>(self) -> impl Layer<S>
    where
        S: Subscriber + for<'a> LookupSpan<'a> + 'static,
    {
        let layer = TranslationLayer(self.clone());
        layer.with_filter(dynamic_filter_fn(move |meta, _| self.enabled(meta)))
    }

    pub fn install(self) -> Result<(), SetGlobalDefaultError> {
        let layer = TranslationLayer(self.clone());
        let filter = dynamic_filter_fn(move |meta, _| self.enabled(meta));
        let subscriber = tracing_subscriber::registry().with(layer).with(filter);
        tracing_core::dispatcher::set_global_default(Dispatch::new(subscriber))
    }

    fn enabled(&self, meta: &Metadata<'_>) -> bool {
        let Some(context) = Context::current_if_enabled() else {
            return false;
        };
        if meta.is_span() {
            return self.span_fields;
        }
        self.accepts(meta) && context.prepare(&event_name(meta)).is_some()
    }

    fn accepts(&self, meta: &Metadata<'_>) -> bool {
        let level = *meta.level();
        match &self.filter {
            Some(accept) => Context::suppress(|| accept(meta.target(), level)),
            None => matches!(level, Level::INFO | Level::WARN | Level::ERROR),
        }
    }
}

#[derive(Default)]
struct Recorded(BTreeMap<&'static str, JsonValue>);

impl Visit for Recorded {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.0.insert(field.name(), value.into());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name(), value.into());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name(), value.into());
    }

    fn record_i128(&mut self, field: &Field, value: i128) {
        let value = serde_json::to_value(value).unwrap_or_else(|_| value.to_string().into());
        self.0.insert(field.name(), value);
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        let value = serde_json::to_value(value).unwrap_or_else(|_| value.to_string().into());
        self.0.insert(field.name(), value);
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name(), value.into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name(), value.into());
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.0.insert(field.name(), value.to_string().into());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.insert(field.name(), format!("{value:?}").into());
    }
}

struct Keys(Vec<&'static str>);

impl Visit for Keys {
    fn record_debug(&mut self, field: &Field, _: &dyn fmt::Debug) {
        self.0.push(field.name());
    }
}

struct TranslationLayer(Translator);

impl<S> Layer<S> for TranslationLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: layer::Context<'_, S>) {
        if !self.0.span_fields || Context::current_if_enabled().is_none() {
            return;
        }
        let Some(span) = ctx.span(id) else {
            return;
        };
        if span.extensions().get::<Recorded>().is_some() {
            return;
        }
        let mut fields = Recorded::default();
        Context::suppress(|| attrs.record(&mut fields));
        span.extensions_mut().insert(fields);
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: layer::Context<'_, S>) {
        if !self.0.span_fields {
            return;
        }
        let Some(span) = ctx.span(id) else {
            return;
        };
        if Context::current_if_enabled().is_none() {
            let mut keys = Keys(Vec::new());
            values.record(&mut keys);
            if let Some(fields) = span.extensions_mut().get_mut::<Recorded>() {
                for key in keys.0 {
                    fields.0.remove(key);
                }
            }
            return;
        }
        let mut delta = Recorded::default();
        Context::suppress(|| values.record(&mut delta));
        let mut extensions = span.extensions_mut();
        if let Some(fields) = extensions.get_mut::<Recorded>() {
            fields.0.append(&mut delta.0);
        } else {
            extensions.insert(delta);
        }
    }

    fn on_event(&self, event: &tracing_core::Event<'_>, ctx: layer::Context<'_, S>) {
        let Some(context) = Context::current_if_enabled() else {
            return;
        };
        let normalized = event.normalized_metadata();
        let meta = normalized.as_ref().unwrap_or_else(|| event.metadata());
        if !self.0.accepts(meta) {
            return;
        }
        let name = match &normalized {
            Some(log) => Cow::Owned(event_name(log).into_owned()),
            None => event_name(event.metadata()),
        };
        let name = match &name {
            Cow::Borrowed(name) => EventName::Static(name),
            Cow::Owned(name) => EventName::Borrowed(name),
        };
        let Some(pending) = context.prepare(name) else {
            return;
        };
        let mut fields = Recorded::default();
        Context::suppress(|| event.record(&mut fields));
        if normalized.is_some() {
            fields.0.retain(|key, _| !key.starts_with("log."));
        }
        if self.0.span_fields
            && let Some(scope) = ctx.event_scope(event)
        {
            for span in scope {
                let extensions = span.extensions();
                let Some(parent) = extensions.get::<Recorded>() else {
                    continue;
                };
                for (&key, value) in &parent.0 {
                    if !matches!(key, "message" | "level" | "callsite") {
                        fields.0.entry(key).or_insert_with(|| value.clone());
                    }
                }
            }
        }
        let mut body = Vec::with_capacity(fields.0.len() + 2);
        for (&key, value) in &fields.0 {
            body.push((key, Value::from(value)));
        }
        if !fields.0.contains_key("level") {
            let level = match *meta.level() {
                Level::ERROR => "error",
                Level::WARN => "warn",
                Level::INFO => "info",
                Level::DEBUG => "debug",
                Level::TRACE => "trace",
            };
            body.push(("level", Value::Str(level)));
        }
        let location;
        if let Some((file, line)) = meta.file().zip(meta.line())
            && !fields.0.contains_key("callsite")
        {
            location = [("file", Value::Str(file)), ("line", line.into())];
            body.push(("callsite", Value::Object(&location)));
        }
        pending.emit(Fields(&body));
    }
}

fn normalize(name: &str) -> Cow<'_, str> {
    if name.contains("::") {
        return Cow::Owned(name.replace("::", "."));
    }
    Cow::Borrowed(name)
}

fn event_name<'a>(meta: &Metadata<'a>) -> Cow<'a, str> {
    let mut target = normalize(meta.target());
    let name = meta.name();
    if name.is_empty() || is_generated_event_name(name, meta) {
        return if target.is_empty() {
            Cow::Borrowed("tracing.event")
        } else {
            target
        };
    }
    if meta.callsite() == meta.as_log().as_trace().callsite() {
        return if target.is_empty() {
            Cow::Borrowed("log.record")
        } else {
            target
        };
    }
    let name = normalize(name);
    if target.is_empty()
        || target == name
        || name
            .strip_prefix(target.as_ref())
            .is_some_and(|rest| rest.starts_with('.'))
    {
        return name;
    }
    let qualified = target.to_mut();
    qualified.push('.');
    qualified.push_str(&name);
    target
}

fn is_generated_event_name(name: &str, meta: &Metadata<'_>) -> bool {
    let Some(rest) = name.strip_prefix("event ") else {
        return false;
    };
    let (Some(file), Some(line)) = (meta.file(), meta.line()) else {
        return false;
    };
    let Some(line_str) = rest.strip_prefix(file).and_then(|s| s.strip_prefix(':')) else {
        return false;
    };
    !line_str.is_empty() && line_str.parse::<u32>().ok() == Some(line)
}
