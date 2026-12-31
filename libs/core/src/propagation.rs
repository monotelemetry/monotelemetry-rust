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

use baggage::Baggage;
use baggage::HEADER_NAME as BAGGAGE;
use scopes::Key;
use tracecontext::TRACEPARENT;
use tracecontext::TRACESTATE;
pub use tracecontext::TraceContext;

use crate::Scope;

static REMOTE: Key<TraceContext> = Key::new();

/// Derives a request scope from a local base and incoming headers. Return all values
/// for each lowercase header name in wire order, matching names case-insensitively.
///
/// Local fields and their properties take precedence. Oversized Baggage is ignored.
/// Missing or invalid Trace Context clears any incoming trace on the base for this request.
/// Trace headers stay separate from event fields.
///
/// ```rust
/// use monotelemetry_core::Scope;
/// use monotelemetry_core::propagation;
///
/// let base = Scope::default().with("region", "eu");
/// let request = propagation::receive(&base, |name| {
///     (name == "baggage").then_some("region=us,file_id=F42".as_bytes())
/// });
/// assert_eq!(request.get("file_id"), Some("F42"));
/// assert_eq!(request.get("region"), Some("eu"));
/// assert_eq!(base.get("file_id"), None);
/// ```
pub fn receive<'a, I>(base: &Scope, values: impl Fn(&'static str) -> I) -> Scope
where
    I: IntoIterator<Item = &'a [u8]>,
{
    let scope = match TraceContext::extract(values(TRACEPARENT), values(TRACESTATE)) {
        Some(trace) => Scope(base.0.with(&REMOTE, trace)),
        None => Scope(base.0.without(&REMOTE)),
    };
    let Ok(mut incoming) = Baggage::from_headers(values(BAGGAGE)) else {
        return scope;
    };
    incoming.retain(|key, _| scope.get(key).is_none());
    if incoming.is_empty() {
        return scope;
    }
    let mut local = Baggage::from(scope.context());
    local.extend_from(&incoming);
    scope.with_context(local.into())
}

/// Returns the incoming trace for forwarding or explicit correlation.
///
/// ```rust
/// use monotelemetry_core::Scope;
/// use monotelemetry_core::propagation;
///
/// let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
/// let request = propagation::receive(&Scope::default(), |name| {
///     (name == "traceparent").then_some(parent.as_bytes())
/// });
/// let trace = propagation::trace_context(&request).unwrap();
/// assert_eq!(trace.traceparent(), parent);
/// assert!(request.context().is_empty());
/// ```
pub fn trace_context(scope: &Scope) -> Option<&TraceContext> {
    scope.0.get(&REMOTE)
}
