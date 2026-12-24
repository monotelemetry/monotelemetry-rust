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

struct Started {
    scope: Scope,
    fields: Map<String, Json>,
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
            fields: details(&data),
        };
        self.scopes.lock().unwrap().insert(key, started);
    }

    fn on_end(&self, span: SpanData) {
        let key = (span.span_context.trace_id(), span.span_context.span_id());
        let Some(Started { scope, fields }) = self.scopes.lock().unwrap().remove(&key) else {
            return;
        };
        let _guard = Context::new()
            .with_remote_span_context(span.span_context.clone())
            .attach();
        emit(&scope, &span, "span.started", span.start_time, fields);
        for event in span.events.iter() {
            let mut body = attributes(&event.attributes);
            let name = match &event.name {
                Cow::Borrowed(name) => *name,
                Cow::Owned(name) => {
                    body.insert("event_name".into(), name.as_str().into());
                    "span.event"
                }
            };
            emit(&scope, &span, name, event.timestamp, body);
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
                links.push(json!({
                    "trace_id": link.span_context.trace_id().to_string(),
                    "span_id": link.span_context.span_id().to_string(),
                    "attributes": attributes(&link.attributes),
                }));
            }
            body.insert("links".into(), links.into());
        }
        emit(&scope, &span, "span.ended", span.end_time, body);
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        self.scopes.lock().unwrap().clear();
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
    if data.parent_span_id != SpanId::INVALID {
        body.insert(
            "parent_span_id".into(),
            data.parent_span_id.to_string().into(),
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
) {
    let Some(pending) = scope.prepare(name) else {
        return;
    };
    let Ok(time) = Timestamp::try_from(time) else {
        return;
    };
    let fields: Vec<_> = body
        .iter()
        .map(|(k, v)| (k.as_str(), Value::from(v)))
        .collect();
    monotelemetry::__private::emit_at(
        pending,
        time,
        span.instrumentation_scope.name(),
        Fields(&fields),
    );
}
