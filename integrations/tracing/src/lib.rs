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

#![deny(missing_docs)]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

use std::collections::BTreeMap;
use std::fmt;
use std::sync::OnceLock;
use std::time::Instant;

use monotelemetry::Context;
use monotelemetry::Scope;
use monotelemetry::event::Body;
use monotelemetry::event::Value;
use monotelemetry::event::capture;
use monotelemetry::sink::suppress;
use monotelemetry_core::dispatch::prepare;
use tracing_core::Dispatch;
use tracing_core::Metadata;
use tracing_core::Subscriber;
use tracing_core::dispatcher::SetGlobalDefaultError;
use tracing_core::dispatcher::WeakDispatch;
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

/// Creates a layer to add to an existing subscriber. Its filter applies only to this layer.
///
/// ```rust
/// use tracing_subscriber::layer::SubscriberExt;
///
/// let subscriber = tracing_subscriber::registry().with(monotelemetry_tracing::layer());
/// tracing::subscriber::with_default(subscriber, || tracing::info!("upload accepted"));
/// ```
pub fn layer<S>() -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a> + 'static,
{
    TranslationLayer::default().with_filter(dynamic_filter_fn(|meta, _| enabled(meta)))
}

/// Adds fields to the completion event using the closing span’s ID and subscriber.
/// The callback runs only for accepted spans and leaves the active scope unchanged.
///
/// ```rust
/// use tracing_subscriber::layer::SubscriberExt;
///
/// let capture = monotelemetry_tracing::layer_with_span_context(|_, _, fields| {
///     if let Some(name) = std::thread::current().name() {
///         fields.insert("closing_thread".into(), name.to_owned().into());
///     }
/// });
/// let subscriber = tracing_subscriber::registry().with(capture);
/// ```
pub fn layer_with_span_context<S>(
    enrich: impl Fn(&span::Id, &Dispatch, &mut Context) + Send + Sync + 'static,
) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a> + 'static,
{
    TranslationLayer {
        enrich: Some(Box::new(enrich)),
        dispatch: OnceLock::new(),
    }
    .with_filter(dynamic_filter_fn(|meta, _| enabled(meta)))
}

/// Installs the translator on a global registry. Returns an error if a
/// global subscriber already exists.
///
/// ```rust
/// monotelemetry::init("uploads", monotelemetry::sink::TerminalSink::new()).unwrap();
/// monotelemetry_tracing::install().unwrap();
/// tracing::info!(size_bytes = 4096, "upload accepted");
/// ```
pub fn install() -> Result<(), SetGlobalDefaultError> {
    let subscriber = tracing_subscriber::registry()
        .with(TranslationLayer::default())
        .with(dynamic_filter_fn(|meta, _| enabled(meta)));
    tracing_core::dispatcher::set_global_default(Dispatch::new(subscriber))
}

fn enabled(meta: &Metadata<'_>) -> bool {
    let name = if meta.is_span() {
        "span"
    } else {
        event_name(meta)
    };
    prepare(&Scope::current(), name).is_some()
}

#[derive(Default)]
struct Recorded {
    values: BTreeMap<&'static str, Value>,
    error: Option<&'static str>,
}

impl Recorded {
    fn summary(mut self, meta: &Metadata<'_>, started: Instant) -> Body {
        let duration = started.elapsed();
        let kind = self.take_tag(
            "otel.kind",
            &["internal", "client", "server", "producer", "consumer"],
        );
        let status = self.take_tag("otel.status_code", &["unset", "ok", "error"]);
        let name = if self
            .values
            .get("otel.name")
            .and_then(Value::as_str)
            .is_some()
        {
            self.values.remove("otel.name").unwrap()
        } else {
            Value::from_static(meta.name())
        };
        let mut body = Body::from([
            ("span_name", name),
            ("kind", Value::from_static(kind.unwrap_or("internal"))),
            ("duration_s", duration.as_secs_f64().into()),
            ("status", Value::from_static(status.unwrap_or("unset"))),
        ]);
        if self
            .values
            .get("otel.status_message")
            .and_then(Value::as_str)
            .is_some()
            && let Some(message) = self.values.remove("otel.status_message")
        {
            body.insert("status_message".into(), message);
        }
        body.insert("attributes".into(), self.values.into_iter().collect());
        body
    }

    fn take_tag(&mut self, key: &str, values: &[&'static str]) -> Option<&'static str> {
        let text = self.values.get(key)?.as_str()?;
        let value = values
            .iter()
            .copied()
            .find(|value| value.eq_ignore_ascii_case(text))?;
        self.values.remove(key);
        Some(value)
    }

    fn insert(&mut self, field: &Field, value: Value) {
        let key = field.name();
        if self.error == Some(key) {
            self.error = None;
        }
        self.values.insert(key, value);
    }
}

impl Visit for Recorded {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.insert(field, value.into());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.insert(field, value.into());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.insert(field, value.into());
    }

    fn record_i128(&mut self, field: &Field, value: i128) {
        self.insert(field, capture(&value));
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        self.insert(field, capture(&value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field, value.into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, value.into());
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.insert(field, value.to_string().into());
        if self.error.is_none() {
            self.error = Some(field.name());
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.insert(field, format!("{value:?}").into());
    }
}

fn source<'a>(meta: &'a Metadata<'_>) -> (Option<&'a str>, Option<String>) {
    let (target, module) = (meta.target(), meta.module_path());
    let (file, line) = (meta.file(), meta.line());
    let component = if target.is_empty() {
        module.unwrap_or_default()
    } else {
        target
    };
    let file = file.unwrap_or_default();
    let location = match line {
        Some(line) => Some(format!("{file}:{line}")),
        None if !file.is_empty() => Some(file.to_owned()),
        None => None,
    };
    ((!component.is_empty()).then_some(component), location)
}

struct ActiveSpan {
    scope: Scope,
    started: Instant,
    fields: Recorded,
}

type Enrich = dyn Fn(&span::Id, &Dispatch, &mut Context) + Send + Sync;

#[derive(Default)]
struct TranslationLayer {
    enrich: Option<Box<Enrich>>,
    dispatch: OnceLock<WeakDispatch>,
}

impl<S> Layer<S> for TranslationLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_register_dispatch(&self, dispatch: &Dispatch) {
        if self.enrich.is_some() {
            self.dispatch.get_or_init(|| dispatch.downgrade());
        }
    }

    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        if span.extensions().get::<ActiveSpan>().is_some() {
            return;
        }
        let mut active = ActiveSpan {
            scope: Scope::current(),
            started: Instant::now(),
            fields: Recorded::default(),
        };
        suppress(|| attrs.record(&mut active.fields));
        span.extensions_mut().insert(active);
    }

    fn on_close(&self, id: span::Id, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(&id) else {
            return;
        };
        let Some(active) = span.extensions_mut().remove::<ActiveSpan>() else {
            return;
        };
        let Some(pending) = prepare(&active.scope, "span") else {
            return;
        };
        let (component, location) = source(span.metadata());
        let body = active.fields.summary(span.metadata(), active.started);
        pending.emit(component, location, |_, fields| {
            if let Some(enrich) = &self.enrich
                && let Some(dispatch) = self.dispatch.get().and_then(WeakDispatch::upgrade)
            {
                enrich(&id, &dispatch, fields);
            }
            body
        });
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        if prepare(&Scope::current(), "span").is_none() {
            let mut keys = Vec::new();
            values.record(&mut |field: &Field, _: &dyn fmt::Debug| keys.push(field.name()));
            if let Some(active) = span.extensions_mut().get_mut::<ActiveSpan>() {
                for key in keys {
                    active.fields.values.remove(key);
                }
            }
            return;
        }
        let mut delta = Recorded::default();
        suppress(|| values.record(&mut delta));
        if let Some(active) = span.extensions_mut().get_mut::<ActiveSpan>() {
            active.fields.values.append(&mut delta.values);
        }
    }

    fn on_event(&self, event: &tracing_core::Event<'_>, _: layer::Context<'_, S>) {
        let scope = Scope::current();
        let normalized = event.normalized_metadata();
        let meta = normalized.as_ref().unwrap_or_else(|| event.metadata());
        let Some(pending) = prepare(&scope, event_name(meta)) else {
            return;
        };
        let mut fields = Recorded::default();
        suppress(|| event.record(&mut fields));
        if normalized.is_some() {
            fields.values.retain(|key, _| !key.starts_with("log."));
        }
        fields
            .values
            .entry("level")
            .or_insert_with(|| meta.level().as_str().to_ascii_lowercase().into());
        let error = fields.error.filter(|key| fields.values.contains_key(key));
        let (component, location) = source(meta);
        pending.emit(component, location, |source, _| {
            if let Some(key) = error
                && !source.contains_key("error_field")
            {
                source.insert("error_field".into(), key.into());
            }
            fields.values.into_iter().collect()
        });
    }
}

fn event_name(meta: &Metadata<'_>) -> &'static str {
    let name = meta.name();
    if name.is_empty()
        || is_generated_location(meta)
        || meta.callsite() == meta.as_log().as_trace().callsite()
    {
        return "log";
    }
    name
}

fn is_generated_location(meta: &Metadata<'_>) -> bool {
    let Some(file) = meta.file() else {
        return false;
    };
    let Some(line) = meta.line() else {
        return false;
    };
    meta.name()
        .strip_prefix("event ")
        .and_then(|name| name.strip_prefix(file))
        .and_then(|s| s.strip_prefix(':'))
        .is_some_and(|s| s.parse::<u32>() == Ok(line))
}
