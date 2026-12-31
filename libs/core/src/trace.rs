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

//! The incoming W3C Trace Context shared by transport adapters.

use scopes::Key;
use tracecontext::TraceContext;

use crate::Scope;

static REMOTE: Key<TraceContext> = Key::new();

/// Borrows the incoming trace without entering the scope.
///
/// ```rust
/// use monotelemetry_core::Scope;
/// use monotelemetry_core::trace;
/// assert!(trace::get(&Scope::default()).is_none());
/// ```
pub fn get(scope: &Scope) -> Option<&TraceContext> {
    scope.0.get(&REMOTE)
}

/// Derives a scope with the incoming trace replaced or cleared. Other bindings stay intact.
///
/// ```rust
/// use monotelemetry_core::Scope;
/// use monotelemetry_core::trace;
/// use tracecontext::TraceContext;
///
/// let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
/// let request = trace::with(&Scope::default(), TraceContext::from_headers(parent, None));
/// assert_eq!(trace::get(&request).unwrap().traceparent(), parent);
/// assert!(trace::get(&trace::with(&request, None)).is_none());
/// ```
pub fn with(base: &Scope, incoming: Option<TraceContext>) -> Scope {
    match incoming {
        Some(trace) => Scope(base.0.with(&REMOTE, trace)),
        None => Scope(base.0.without(&REMOTE)),
    }
}
