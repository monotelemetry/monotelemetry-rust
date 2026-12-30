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

use std::borrow::Cow;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;
use std::time::SystemTime;

use monotelemetry::__private::to_json;
use monotelemetry_core::__private::PendingEvent;
use monotelemetry_core::__private::current_or_parent;
use monotelemetry_core::Body;
use monotelemetry_core::Scope;
use serde_json::Value as JsonValue;
use tracing_core::Dispatch;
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
use tracing_subscriber::registry::SpanRef;

/// Capture `tracing` events and completed spans using the active MonoTelemetry emitter.
///
/// ```rust
/// use monotelemetry_tracing::Translator;
///
/// monotelemetry::init("uploads", monotelemetry::sink::TerminalSink::new()).unwrap();
/// Translator::new().install().unwrap();
/// tracing::info!(size_bytes = 4096, "upload accepted");
/// ```
#[derive(Clone, Copy, Default)]
pub struct Translator;

impl Translator {
    /// Creates a translator without installing a global subscriber.
    ///
    /// ```rust
    /// let translator = monotelemetry_tracing::Translator::new();
    /// translator.install().unwrap();
    /// ```
    pub const fn new() -> Self {
        Self
    }

    /// Creates a layer to add to an existing subscriber. Its filter applies only to this layer.
    ///
    /// ```rust
    /// use monotelemetry_tracing::Translator;
    /// use tracing_subscriber::layer::SubscriberExt;
    ///
    /// let subscriber = tracing_subscriber::registry().with(Translator::new().layer());
    /// tracing::subscriber::with_default(subscriber, || tracing::info!("upload accepted"));
    /// ```
    pub fn layer<S>(self) -> impl Layer<S>
    where
        S: Subscriber + for<'a> LookupSpan<'a> + 'static,
    {
        self.layer_with_span_context(|_| UnboundSpan::enter)
    }

    #[doc(hidden)]
    pub fn layer_with_span_context<S, F, G>(
        self,
        register: impl Fn(&Dispatch) -> F + Send + Sync + 'static,
    ) -> impl Layer<S>
    where
        S: Subscriber + for<'a> LookupSpan<'a> + 'static,
        F: Fn(&span::Id) -> G + Send + Sync + 'static,
    {
        let layer = TranslationLayer::new(register);
        let active = layer.active.clone();
        layer.with_filter(dynamic_filter_fn(move |meta, _| enabled(meta, &active)))
    }

    /// Installs this translator on a global registry. Returns an error if a
    /// global subscriber already exists.
    ///
    /// ```rust
    /// monotelemetry::init("uploads", monotelemetry::sink::TerminalSink::new()).unwrap();
    /// monotelemetry_tracing::Translator::new().install().unwrap();
    /// tracing::info!(size_bytes = 4096, "upload accepted");
    /// ```
    pub fn install(self) -> Result<(), SetGlobalDefaultError> {
        let layer = TranslationLayer::new(|_| UnboundSpan::enter);
        let active = layer.active.clone();
        let subscriber = tracing_subscriber::registry()
            .with(layer)
            .with(dynamic_filter_fn(move |meta, _| enabled(meta, &active)));
        tracing_core::dispatcher::set_global_default(Dispatch::new(subscriber))
    }
}

fn enabled(meta: &Metadata<'_>, active: &AtomicUsize) -> bool {
    let mut may_inherit = false;
    let scope = current_or_parent(|| {
        may_inherit = active.load(Ordering::Relaxed) != 0;
        None
    });
    may_inherit
        || scope.is_some_and(|scope| meta.is_span() || scope.prepare(event_name(meta)).is_some())
}

fn span_scope<'a, S: LookupSpan<'a>>(span: Option<SpanRef<'a, S>>) -> Option<Scope> {
    span?
        .extensions()
        .get::<ActiveSpan>()
        .map(|active| active.scope.clone())
}

#[derive(Default)]
struct Recorded {
    values: BTreeMap<&'static str, JsonValue>,
    error: Option<&'static str>,
}

impl Recorded {
    fn take_tag(&mut self, key: &str, values: &[&'static str]) -> Option<&'static str> {
        let text = self.values.get(key)?.as_str()?;
        let value = values
            .iter()
            .copied()
            .find(|value| value.eq_ignore_ascii_case(text))?;
        self.values.remove(key);
        Some(value)
    }

    fn insert(&mut self, field: &Field, value: JsonValue) {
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
        self.insert(field, to_json(&value));
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        self.insert(field, to_json(&value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field, value.into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, value.into());
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.insert(field, to_json(&format_args!("{value}")));
        if self.error.is_none() {
            self.error = Some(field.name());
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.insert(field, to_json(&format_args!("{value:?}")));
    }
}

fn emit_record(
    pending: PendingEvent<'_>,
    time: SystemTime,
    meta: &Metadata<'_>,
    body: Body,
    error_field: Option<&str>,
) {
    let (target, module) = (meta.target(), meta.module_path());
    let (file, line) = (meta.file(), meta.line());
    let component = if target.is_empty() {
        module.unwrap_or_default()
    } else {
        target
    };
    let file = file.unwrap_or_default();
    let location = match line {
        Some(line) => Some(Cow::Owned(format!("{file}:{line}"))),
        None if !file.is_empty() => Some(Cow::Owned(file.to_owned())),
        None => None,
    };
    pending.emit(
        (!component.is_empty()).then(|| component.to_owned().into()),
        location,
        |source| {
            if let Some(key) = error_field
                && !source.contains_key("error_field")
            {
                source.insert("error_field".into(), key.into());
            }
            body
        },
        time,
    );
}

struct ActiveSpan {
    scope: Scope,
    time: SystemTime,
    started: Instant,
}

impl ActiveSpan {
    fn summary(
        &self,
        meta: &Metadata<'_>,
        mut fields: Recorded,
    ) -> Option<(PendingEvent<'_>, Body)> {
        let duration = self.started.elapsed();
        let pending = self.scope.prepare("span")?;
        let kind = fields.take_tag(
            "otel.kind",
            &["internal", "client", "server", "producer", "consumer"],
        );
        let status = fields.take_tag("otel.status_code", &["unset", "ok", "error"]);
        let name = match fields.values.get("otel.name") {
            Some(JsonValue::String(_)) => fields.values.remove("otel.name").unwrap(),
            _ => meta.name().into(),
        };
        let mut body = Body::from([
            ("span_name", name),
            ("kind", kind.unwrap_or("internal").into()),
            ("duration_s", duration.as_secs_f64().into()),
            ("status", status.unwrap_or("unset").into()),
        ]);
        if fields
            .values
            .get("otel.status_message")
            .is_some_and(JsonValue::is_string)
            && let Some(message) = fields.values.remove("otel.status_message")
        {
            body.insert("status_message".into(), message);
        }
        body.insert("attributes".into(), fields.values.into_iter().collect());
        Some((pending, body))
    }
}

thread_local! {
    static UNBOUND_SPAN: Cell<bool> = const { Cell::new(false) };
}

#[doc(hidden)]
pub fn is_unbound_span() -> bool {
    UNBOUND_SPAN.get()
}

struct UnboundSpan(bool);

impl UnboundSpan {
    fn enter(_: &span::Id) -> Self {
        Self(UNBOUND_SPAN.replace(true))
    }
}

impl Drop for UnboundSpan {
    fn drop(&mut self) {
        UNBOUND_SPAN.set(self.0);
    }
}

struct TranslationLayer<R, F> {
    active: Arc<AtomicUsize>,
    register: R,
    enter: OnceLock<F>,
}

impl<R: Fn(&Dispatch) -> F, F> TranslationLayer<R, F> {
    fn new(register: R) -> Self {
        Self {
            active: Arc::default(),
            register,
            enter: OnceLock::new(),
        }
    }
}

impl<S, R, F, G> Layer<S> for TranslationLayer<R, F>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    R: Fn(&Dispatch) -> F + 'static,
    F: Fn(&span::Id) -> G + 'static,
{
    fn on_register_dispatch(&self, dispatch: &Dispatch) {
        self.enter.get_or_init(|| (self.register)(dispatch));
    }

    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let Some(scope) = current_or_parent(|| span_scope(span.parent())) else {
            return;
        };
        if span.extensions().get::<Recorded>().is_some() {
            return;
        }
        let active = ActiveSpan {
            scope,
            time: SystemTime::now(),
            started: Instant::now(),
        };
        let mut fields = Recorded::default();
        Scope::suppress(|| attrs.record(&mut fields));
        let mut extensions = span.extensions_mut();
        self.active.fetch_add(1, Ordering::Relaxed);
        extensions.insert(active);
        extensions.insert(fields);
    }

    fn on_close(&self, id: span::Id, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(&id) else {
            return;
        };
        let mut extensions = span.extensions_mut();
        let Some(active) = extensions.remove::<ActiveSpan>() else {
            return;
        };
        self.active.fetch_sub(1, Ordering::Relaxed);
        let fields = extensions.remove::<Recorded>().unwrap_or_default();
        drop(extensions);
        let Some((pending, body)) = active.summary(span.metadata(), fields) else {
            return;
        };

        let _guard = self.enter.get().map(|enter| enter(&id));
        emit_record(pending, active.time, span.metadata(), body, None);
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        if current_or_parent(|| span_scope(ctx.span(id))).is_none() {
            let mut keys = Vec::new();
            values.record(&mut |field: &Field, _: &dyn fmt::Debug| keys.push(field.name()));
            if let Some(fields) = span.extensions_mut().get_mut::<Recorded>() {
                for key in keys {
                    fields.values.remove(key);
                }
            }
            return;
        }
        let mut delta = Recorded::default();
        Scope::suppress(|| values.record(&mut delta));
        let mut extensions = span.extensions_mut();
        if let Some(fields) = extensions.get_mut::<Recorded>() {
            fields.values.append(&mut delta.values);
        } else {
            extensions.insert(delta);
        }
    }

    fn on_event(&self, event: &tracing_core::Event<'_>, ctx: layer::Context<'_, S>) {
        let Some(scope) = current_or_parent(|| span_scope(ctx.event_span(event))) else {
            return;
        };
        let normalized = event.normalized_metadata();
        let meta = normalized.as_ref().unwrap_or_else(|| event.metadata());
        let Some(pending) = scope.prepare(event_name(meta)) else {
            return;
        };
        let mut fields = Recorded::default();
        Scope::suppress(|| event.record(&mut fields));
        if normalized.is_some() {
            fields.values.retain(|key, _| !key.starts_with("log."));
        }
        if let Some(scope) = ctx.event_scope(event) {
            for span in scope {
                let extensions = span.extensions();
                let Some(parent) = extensions.get::<Recorded>() else {
                    continue;
                };
                for (&key, value) in &parent.values {
                    if !matches!(
                        key,
                        "message"
                            | "level"
                            | "otel.kind"
                            | "otel.name"
                            | "otel.status_code"
                            | "otel.status_message"
                    ) {
                        fields.values.entry(key).or_insert_with(|| value.clone());
                    }
                }
            }
        }
        fields
            .values
            .entry("level")
            .or_insert_with(|| meta.level().as_str().to_ascii_lowercase().into());
        let error = fields.error.filter(|key| fields.values.contains_key(key));
        emit_record(
            pending,
            SystemTime::now(),
            meta,
            fields.values.into_iter().collect(),
            error,
        );
    }
}

fn event_name(meta: &Metadata<'_>) -> &'static str {
    let name = meta.name();
    if name.is_empty()
        || is_generated_event_name(name, meta)
        || meta.callsite() == meta.as_log().as_trace().callsite()
    {
        return "log";
    }
    name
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
