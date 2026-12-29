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
use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::SystemTime;

use monotelemetry_core::__private::Origin;
use monotelemetry_core::__private::current_or_parent;
use monotelemetry_core::Scope;
use monotelemetry_core::Timestamp;
use opentelemetry::Array;
use opentelemetry::Context;
use opentelemetry::InstrumentationScope;
use opentelemetry::KeyValue;
use opentelemetry::SpanId;
use opentelemetry::TraceId;
use opentelemetry::Value as Attribute;
use opentelemetry::trace::Span as _;
use opentelemetry::trace::SpanKind;
use opentelemetry::trace::Status;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::Span;
use opentelemetry_sdk::trace::SpanData;
use opentelemetry_sdk::trace::SpanProcessor;
use serde_json::Map;
use serde_json::Value as Json;
use serde_json::json;

use crate::current_span_ids;
use crate::with_span_ids;

static PROCESSORS: AtomicUsize = AtomicUsize::new(0);
type Scopes = HashMap<(TraceId, SpanId), Scope>;

pub enum Kind {
    Span,
    Event { dropped_attributes: u32 },
}

pub struct Original {
    pub scope: InstrumentationScope,
    pub kind: Kind,
}

/// Records completed spans at their start time and span events at their own timestamps, using
/// the scope active at span creation. While installed, native events and captured logs also
/// include the active span IDs. Enable the `trace` feature.
///
/// ```rust
/// use monotelemetry_opentelemetry::SpanEvents;
/// use monotelemetry_opentelemetry::opentelemetry_sdk::trace::SdkTracerProvider;
///
/// let provider = SdkTracerProvider::builder()
///     .with_span_processor(SpanEvents::default())
///     .build();
/// provider.shutdown().unwrap();
/// ```
pub struct SpanEvents {
    scopes: Mutex<Option<Scopes>>,
}

impl Default for SpanEvents {
    fn default() -> Self {
        let _ = monotelemetry_core::__private::SPAN_CONTEXT.set(|fields| {
            if PROCESSORS.load(Ordering::Relaxed) == 0 {
                return fields;
            }
            current_span_ids(fields)
        });
        PROCESSORS.fetch_add(1, Ordering::Relaxed);
        Self {
            scopes: Mutex::new(Some(HashMap::new())),
        }
    }
}

impl Drop for SpanEvents {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

impl fmt::Debug for SpanEvents {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpanEvents").finish_non_exhaustive()
    }
}

impl SpanProcessor for SpanEvents {
    fn on_start(&self, span: &mut Span, _: &Context) {
        let Some(scope) = current_or_parent(|| None) else {
            return;
        };
        if !span.is_recording() {
            return;
        }
        let context = span.span_context();
        let key = (context.trace_id(), context.span_id());
        if let Some(scopes) = self.scopes.lock().unwrap().as_mut() {
            scopes.insert(key, scope);
        }
    }

    fn on_end(&self, mut span: SpanData) {
        let key = (span.span_context.trace_id(), span.span_context.span_id());
        let Some(scope) = self
            .scopes
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|scopes| scopes.remove(&key))
        else {
            return;
        };
        let mut body = details(&span);
        if let Ok(duration) = span.end_time.duration_since(span.start_time) {
            body.insert("duration_s".into(), duration.as_secs_f64().into());
        }
        let status = match &span.status {
            Status::Unset => "unset",
            Status::Ok => "ok",
            Status::Error { description } => {
                body.insert("status_message".into(), description.as_ref().into());
                "error"
            }
        };
        body.insert("status".into(), status.into());
        if !span.links.is_empty() {
            let mut links = Vec::with_capacity(span.links.len());
            for link in span.links.iter() {
                let context = &link.span_context;
                let mut item = json!({
                    "trace_id": context.trace_id().to_string(),
                    "span_id": context.span_id().to_string(),
                    "trace_flags": context.trace_flags().to_u8(),
                    "attributes": attributes(&link.attributes),
                });
                let state = context.trace_state().header();
                if !state.is_empty() {
                    item["trace_state"] = state.into();
                }
                if context.is_remote() {
                    item["is_remote"] = true.into();
                }
                if link.dropped_attributes_count > 0 {
                    item["dropped_attributes_count"] = link.dropped_attributes_count.into();
                }
                links.push(item);
            }
            body.insert("links".into(), links.into());
        }
        if span.events.dropped_count > 0 {
            body.insert(
                "dropped_events_count".into(),
                span.events.dropped_count.into(),
            );
        }
        if span.links.dropped_count > 0 {
            body.insert(
                "dropped_links_count".into(),
                span.links.dropped_count.into(),
            );
        }
        emit(
            &scope,
            &span,
            Kind::Span,
            "span".into(),
            span.start_time,
            body,
        );
        for event in std::mem::take(&mut span.events) {
            emit(
                &scope,
                &span,
                Kind::Event {
                    dropped_attributes: event.dropped_attributes_count,
                },
                event.name,
                event.timestamp,
                attributes(&event.attributes),
            );
        }
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        if self.scopes.lock().unwrap().take().is_some() {
            PROCESSORS.fetch_sub(1, Ordering::Relaxed);
        }
        Ok(())
    }
}

fn details(data: &SpanData) -> Map<String, Json> {
    let kind = match data.span_kind {
        SpanKind::Client => "client",
        SpanKind::Server => "server",
        SpanKind::Producer => "producer",
        SpanKind::Consumer => "consumer",
        SpanKind::Internal => "internal",
    };
    let mut body = Map::new();
    body.insert("span_name".into(), data.name.as_ref().into());
    body.insert("kind".into(), kind.into());
    body.insert(
        "trace_flags".into(),
        data.span_context.trace_flags().to_u8().into(),
    );
    if data.parent_span_id != SpanId::INVALID {
        body.insert(
            "parent_span_id".into(),
            data.parent_span_id.to_string().into(),
        );
    }
    if data.parent_span_is_remote {
        body.insert("parent_span_is_remote".into(), true.into());
    }
    let state = data.span_context.trace_state().header();
    if !state.is_empty() {
        body.insert("trace_state".into(), state.into());
    }
    if data.dropped_attributes_count > 0 {
        body.insert(
            "dropped_attributes_count".into(),
            data.dropped_attributes_count.into(),
        );
    }
    body.insert("attributes".into(), attributes(&data.attributes).into());
    body
}

fn attributes(fields: &[KeyValue]) -> Map<String, Json> {
    let mut values = Map::new();
    for pair in fields {
        let value = match &pair.value {
            Attribute::Bool(v) => (*v).into(),
            Attribute::I64(v) => (*v).into(),
            Attribute::F64(v) => (*v).into(),
            Attribute::String(v) => v.as_str().into(),
            Attribute::Array(Array::Bool(v)) => v.as_slice().into(),
            Attribute::Array(Array::I64(v)) => v.as_slice().into(),
            Attribute::Array(Array::F64(v)) => v.as_slice().into(),
            Attribute::Array(Array::String(v)) => {
                v.iter().map(|s| Json::from(s.as_str())).collect()
            }
            other => other.to_string().into(),
        };
        values.insert(pair.key.as_str().to_owned(), value);
    }
    values
}

fn emit(
    scope: &Scope,
    span: &SpanData,
    kind: Kind,
    name: Cow<'static, str>,
    time: SystemTime,
    body: Map<String, Json>,
) {
    let Some(pending) = scope.prepare(name) else {
        return;
    };
    let Ok(time) = Timestamp::try_from(time) else {
        return;
    };
    let attrs = match kind {
        Kind::Span => body.get("attributes").and_then(Json::as_object),
        Kind::Event { .. } => Some(&body),
    };
    let location = if let Some(attrs) = attrs
        && let Some(Json::String(file)) = attrs.get("code.file.path")
        && !file.is_empty()
        && let Some(line) = attrs.get("code.line.number").and_then(Json::as_u64)
        && line > 0
    {
        Some(format!("{file}:{line}"))
    } else {
        None
    };
    let _guard = Context::new()
        .with_remote_span_context(span.span_context.clone())
        .with_value(Original {
            scope: span.instrumentation_scope.clone(),
            kind,
        })
        .attach();
    pending.emit(
        Some(span.instrumentation_scope.name().to_owned().into()),
        location.map(Into::into),
        || body.into(),
        time,
        Origin::Event,
        Some(with_span_ids(scope.context(), &span.span_context)),
    );
}
