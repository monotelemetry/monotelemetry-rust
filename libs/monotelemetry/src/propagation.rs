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

//! W3C Baggage and Trace Context for transport adapters.

use std::borrow::Cow;

use baggage::Baggage;
use baggage::HEADER_NAME as BAGGAGE;
use monotelemetry_core::trace;
use tracecontext::TRACEPARENT;
use tracecontext::TRACESTATE;
pub use tracecontext::TraceContext;

use crate::Context;
use crate::Scope;

/// Derives a request scope from a local base and incoming headers. Return all values
/// for each lowercase header name in wire order, matching names case-insensitively.
///
/// Local fields and their properties take precedence. Oversized Baggage is ignored.
/// Missing or invalid Trace Context clears any incoming trace on the base for this request.
/// Trace headers stay separate from event fields.
///
/// ```rust
/// use monotelemetry::Context;
/// use monotelemetry::Scope;
/// use monotelemetry::propagation;
///
/// let base = Context::default()
///     .with("region", "eu")
///     .attach(&Scope::default());
/// let request = propagation::receive(&base, |name| {
///     (name == "baggage").then_some("region=us,file_id=F42".as_bytes())
/// });
/// let fields = Context::from(&request);
/// assert_eq!(fields.get("file_id"), Some("F42"));
/// assert_eq!(fields.get("region"), Some("eu"));
/// assert_eq!(Context::from(&base).get("file_id"), None);
/// ```
pub fn receive<'a, I>(base: &Scope, values: impl Fn(&'static str) -> I) -> Scope
where
    I: IntoIterator<Item = &'a [u8]>,
{
    let parent = TraceContext::extract(values(TRACEPARENT), values(TRACESTATE));
    let scope = trace::with(base, parent);
    let Ok(mut incoming) = Baggage::from_headers(values(BAGGAGE)) else {
        return scope;
    };
    let context = Context::from(&scope);
    incoming.retain(|key, _| !context.contains_key(key));
    if incoming.is_empty() {
        return scope;
    }
    let mut local = Baggage::from(context);
    local.extend_from(&incoming);
    Context::from(local).attach(&scope)
}

/// Returns the incoming trace for forwarding or explicit correlation.
///
/// ```rust
/// use monotelemetry::Context;
/// use monotelemetry::Scope;
/// use monotelemetry::propagation;
///
/// let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
/// let request = propagation::receive(&Scope::default(), |name| {
///     (name == "traceparent").then_some(parent.as_bytes())
/// });
/// let trace = propagation::trace_context(&request).unwrap();
/// assert_eq!(trace.traceparent(), parent);
/// assert!(Context::from(&request).is_empty());
/// ```
pub fn trace_context(scope: &Scope) -> Option<&TraceContext> {
    trace::get(scope)
}

/// Returns the headers to set on a trusted outgoing request. Supply all existing
/// values for each lowercase name in wire order. Replace all values of each
/// returned name and leave every other header untouched.
///
/// Existing Baggage members take precedence. Either trace header prevents
/// injection of both. An invalid or oversized merge leaves Baggage unchanged.
///
/// ```rust
/// use monotelemetry::Context;
/// use monotelemetry::Scope;
/// use monotelemetry::propagation;
///
/// let file = Context::current()
///     .with("file_id", "F42")
///     .attach(&Scope::current());
/// let mut headers = std::collections::HashMap::from([("baggage", "region=eu".to_owned())]);
/// for (name, value) in propagation::inject(&file, |key| headers.get(key).map(String::as_bytes)) {
///     headers.insert(name, value.into_owned());
/// }
/// assert_eq!(headers["baggage"], "region=eu,file_id=F42");
/// ```
pub fn inject<'a, 's, I>(
    scope: &'s Scope,
    values: impl Fn(&'static str) -> I,
) -> Vec<(&'static str, Cow<'s, str>)>
where
    I: IntoIterator<Item = &'a [u8]>,
{
    let mut headers = Vec::new();
    if let Some(value) = merge_baggage(
        Baggage::from(Context::from(scope)),
        values(BAGGAGE).into_iter(),
    ) {
        headers.push((BAGGAGE, Cow::Owned(value)));
    }
    if let Some(trace) = trace_context(scope)
        && values(TRACEPARENT).into_iter().next().is_none()
        && values(TRACESTATE).into_iter().next().is_none()
    {
        headers.push((TRACEPARENT, Cow::Borrowed(trace.traceparent())));
        if let Some(state) = trace.tracestate() {
            headers.push((TRACESTATE, Cow::Borrowed(state)));
        }
    }
    headers
}

fn merge_baggage<'a>(mut local: Baggage, fields: impl Iterator<Item = &'a [u8]>) -> Option<String> {
    let mut header = String::new();
    let mut multiple = false;
    for field in fields.filter(|field| !field.is_empty()) {
        if !header.is_empty() {
            header.push(',');
            multiple = true;
        }
        if header.len() + field.len() > baggage::MAX_BYTES
            || !field.iter().all(|byte| matches!(byte, b'\t' | b' '..=b'~'))
        {
            return None;
        }
        header.push_str(str::from_utf8(field).ok()?);
    }
    let existing = Baggage::from_header(&header).ok()?;
    local.retain(|key, _| {
        existing.get(key).is_none()
            && key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
    });
    if local.is_empty() {
        return multiple.then_some(header);
    }
    if !header.is_empty() {
        if header.split(',').count() + local.len() > baggage::MAX_MEMBERS {
            return None;
        }
        header.push(',');
    }
    header.push_str(&local.to_header().ok()?);
    (header.len() <= baggage::MAX_BYTES).then_some(header)
}
