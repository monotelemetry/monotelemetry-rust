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

//! W3C header handling shared by framework adapters.

use baggage::Baggage;
use baggage::HEADER_NAME;
use baggage::MAX_BYTES;
use baggage::MAX_MEMBERS;
use tracecontext::TRACEPARENT;
use tracecontext::TRACESTATE;

use crate::Scope;
use crate::TraceContext;

/// Derives a request scope from local bindings and incoming headers. Return all values for each
/// requested header name, compared case-insensitively. Local context keys win. Only accept headers
/// from trusted peers.
///
/// ```rust
/// # use monotelemetry_core::{Scope, propagation::extract};
/// let base = Scope::default().with("project_id", "P7");
/// let request = extract(&base, |name| {
///     (name == "baggage")
///         .then_some(b"project_id=P8,file_id=F42".as_slice())
///         .into_iter()
/// });
/// assert_eq!(request.get("project_id"), Some("P7"));
/// assert_eq!(request.get("file_id"), Some("F42"));
/// ```
pub fn extract<'a, I>(local: &Scope, values: impl Fn(&'static str) -> I) -> Scope
where
    I: Iterator<Item = &'a [u8]>,
{
    let trace = TraceContext::extract(values(TRACEPARENT), values(TRACESTATE));
    let scope = local.with_trace_context(trace);
    let Ok(mut incoming) = Baggage::from_headers(values(HEADER_NAME)) else {
        return scope;
    };
    let mut local = Baggage::from(scope.context());
    incoming.retain(|key, _| local.get(key).is_none());
    if incoming.is_empty() {
        return scope;
    }
    local.extend_from(&incoming);
    scope.with_context(local.into())
}

/// Changes to apply to an outgoing request. Leave fields absent from this iterator untouched.
///
/// ```rust
/// # use monotelemetry_core::{Scope, propagation::inject};
/// let empty = Scope::default();
/// let headers = inject(&empty, |_| std::iter::empty());
/// assert_eq!(headers.iter().count(), 0);
/// ```
pub struct Headers<'a> {
    baggage: Option<String>,
    trace: Option<&'a TraceContext>,
}

impl Headers<'_> {
    /// Yields header names, replacement values and whether to mark the field sensitive.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Scope, propagation::inject};
    /// let file = Scope::default().with("file_id", "F42");
    /// let headers = inject(&file, |_| std::iter::empty());
    /// assert_eq!(
    ///     headers.iter().next(),
    ///     Some(("baggage", "file_id=F42", true))
    /// );
    /// ```
    pub fn iter(&self) -> impl Iterator<Item = (&'static str, &str, bool)> {
        [
            self.baggage
                .as_deref()
                .map(|value| (HEADER_NAME, value, true)),
            self.trace
                .map(|ctx| (TRACEPARENT, ctx.traceparent(), false)),
            self.trace
                .and_then(TraceContext::tracestate)
                .map(|state| (TRACESTATE, state, true)),
        ]
        .into_iter()
        .flatten()
    }
}

/// Merges missing Baggage members and forwards a trace only when both trace headers are absent. If
/// the merged Baggage cannot be encoded, leave the original fields untouched. Only inject on
/// trusted calls.
///
/// ```rust
/// # use monotelemetry_core::{Scope, propagation::inject};
/// let file = Scope::default().with("file_id", "F42");
/// let headers = inject(&file, |name| {
///     (name == "baggage")
///         .then_some(b"file_id=F43".as_slice())
///         .into_iter()
/// });
/// assert!(headers.iter().next().is_none());
/// ```
pub fn inject<'s, 'a, I>(scope: &'s Scope, values: impl Fn(&'static str) -> I) -> Headers<'s>
where
    I: Iterator<Item = &'a [u8]>,
{
    let baggage = inject_baggage(Baggage::from(scope.context()), values(HEADER_NAME));
    let trace = scope
        .trace_context()
        .filter(|_| values(TRACEPARENT).next().is_none() && values(TRACESTATE).next().is_none());
    Headers { baggage, trace }
}

fn inject_baggage<'a>(
    mut local: Baggage,
    existing: impl Iterator<Item = &'a [u8]>,
) -> Option<String> {
    let mut merged = String::new();
    let mut multiple = false;
    for field in existing.filter(|field| !field.is_empty()) {
        if !merged.is_empty() {
            merged.push(',');
            multiple = true;
        }
        if merged.len() + field.len() > MAX_BYTES
            || !field.iter().all(|byte| matches!(byte, b'\t' | b' '..=b'~'))
        {
            return None;
        }
        merged.push_str(str::from_utf8(field).ok()?);
    }
    local.retain(|key, _| {
        key.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
    });
    if merged.is_empty() {
        return if local.is_empty() {
            None
        } else {
            local.to_header().ok()
        };
    }
    let outgoing = Baggage::from_header(&merged).ok()?;
    local.retain(|key, _| outgoing.get(key).is_none());
    if local.is_empty() {
        return multiple.then_some(merged);
    }
    if merged.split(',').count() + local.len() > MAX_MEMBERS {
        return None;
    }
    let extra = local.to_header().ok()?;
    if merged.len() + 1 + extra.len() > MAX_BYTES {
        return None;
    }
    merged.push(',');
    merged.push_str(&extra);
    Some(merged)
}
