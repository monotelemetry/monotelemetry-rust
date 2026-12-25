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
use std::time::Duration;
use std::time::SystemTime;

use monotelemetry::Fields;
use monotelemetry::Scope;
use monotelemetry::Timestamp;
use monotelemetry::Value;
use opentelemetry::Array;
use opentelemetry::Context;
use opentelemetry::InstrumentationScope;
use opentelemetry::KeyValue;
use opentelemetry::SpanId;
use opentelemetry::TraceId;
use opentelemetry::Value as Attribute;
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

pub struct Original {
    pub scope: InstrumentationScope,
    pub flat: bool,
}

struct Started {
    scope: Scope,
    initial: Option<SpanData>,
}

#[derive(Default)]
pub struct SpanEvents {
    scopes: Mutex<HashMap<(TraceId, SpanId), Started>>,
}

impl fmt::Debug for SpanEvents {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpanEvents").finish_non_exhaustive()
    }
}

impl SpanProcessor for SpanEvents {
    fn on_start(&self, span: &mut Span, _: &Context) {
        let Some(mut scope) = Scope::current_if_enabled() else {
            return;
        };
        let Some(data) = span.exported_data() else {
            return;
        };
        let context = &data.span_context;
        let key = (context.trace_id(), context.span_id());
        if scope.get("trace_id").is_none() {
            scope = scope.with("trace_id", key.0);
        }
        if scope.get("span_id").is_none() {
            scope = scope.with("span_id", key.1);
        }
        let started = Started {
            scope,
            initial: Some(data),
        };
        self.scopes.lock().unwrap().insert(key, started);
    }

    fn on_end(&self, span: SpanData) {
        let key = (span.span_context.trace_id(), span.span_context.span_id());
        let Some(Started { scope, initial }) = self.scopes.lock().unwrap().remove(&key) else {
            return;
        };
        if let Some(data) = initial {
            emit_start(&scope, &data);
        }
        for event in span.events.iter() {
            let attrs = attributes(&event.attributes);
            let mut body = Map::new();
            let name = match &event.name {
                Cow::Borrowed(name) => *name,
                Cow::Owned(name) => {
                    body.insert("event_name".into(), name.as_str().into());
                    "span.event"
                }
            };
            if event.dropped_attributes_count > 0 {
                body.insert(
                    "dropped_attributes_count".into(),
                    event.dropped_attributes_count.into(),
                );
            }
            let flat = body.is_empty();
            if flat {
                body = attrs;
            } else {
                body.insert("attributes".into(), attrs.into());
            }
            emit(&scope, &span, name, event.timestamp, body, flat);
        }
        let mut body = details(&span);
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
        emit(&scope, &span, "span.ended", span.end_time, body, false);
    }

    fn force_flush(&self) -> OTelSdkResult {
        let mut pending = Vec::new();
        for started in self.scopes.lock().unwrap().values_mut() {
            if let Some(data) = started.initial.take() {
                pending.push((started.scope.clone(), data));
            }
        }
        for (scope, data) in pending {
            emit_start(&scope, &data);
        }
        Ok(())
    }

    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        let pending = std::mem::take(&mut *self.scopes.lock().unwrap());
        for started in pending.into_values() {
            if let Some(data) = started.initial {
                emit_start(&started.scope, &data);
            }
        }
        Ok(())
    }
}

fn emit_start(scope: &Scope, span: &SpanData) {
    emit(
        scope,
        span,
        "span.started",
        span.start_time,
        details(span),
        false,
    );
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
    name: &'static str,
    time: SystemTime,
    body: Map<String, Json>,
    flat: bool,
) {
    let Some(pending) = scope.prepare(name) else {
        return;
    };
    let Ok(time) = Timestamp::try_from(time) else {
        return;
    };
    let attrs = if flat {
        Some(&body)
    } else {
        body.get("attributes").and_then(Json::as_object)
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
    let fields: Vec<_> = body
        .iter()
        .map(|(k, v)| (k.as_str(), Value::from(v)))
        .collect();
    let _guard = Context::new()
        .with_remote_span_context(span.span_context.clone())
        .with_value(Original {
            scope: span.instrumentation_scope.clone(),
            flat,
        })
        .attach();
    monotelemetry::__private::emit_at(
        pending,
        time,
        span.instrumentation_scope.name(),
        location.as_deref(),
        Fields(&fields),
    );
}
