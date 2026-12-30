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

#![cfg_attr(docsrs, feature(doc_cfg))]
#![deny(missing_docs)]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

use baggage::Baggage;
use baggage::HEADER_NAME as BAGGAGE;
use http::HeaderValue;
use monotelemetry_core::Scope;
use monotelemetry_core::ScopedExt;
use poem::Endpoint;
use poem::IntoResponse;
use poem::Middleware;
use poem::Request;
use poem::Response;
use poem::Result;
use tracecontext::TRACEPARENT;
use tracecontext::TRACESTATE;
use tracecontext::TraceContext;

use crate::body::ScopedBody;

mod body;

/// Returns a configuration that propagates W3C Baggage and Trace Context.
///
/// ```rust
/// use poem::EndpointExt;
/// use poem::Route;
///
/// let internal = Route::new().with(monotelemetry_poem::propagate());
/// ```
pub fn propagate() -> Propagator {
    Propagator::default()
}

/// Poem middleware that extracts incoming context for each request.
///
/// ```rust
/// use monotelemetry_poem::Propagator;
/// use monotelemetry_poem::propagate;
/// let middleware: Propagator = propagate();
/// ```
#[derive(Clone, Default)]
pub struct Propagator {
    local: Scope,
}

impl Propagator {
    /// Sets the base scope for inbound requests. The default is empty. Its local context values
    /// take precedence over incoming fields.
    ///
    /// ```rust
    /// use monotelemetry_core::Scope;
    ///
    /// let base = Scope::default().with("region", "eu");
    /// let middleware = monotelemetry_poem::propagate().with_scope(base);
    /// ```
    pub fn with_scope(mut self, scope: Scope) -> Self {
        self.local = scope;
        self
    }
}

/// An endpoint wrapped by [`Propagator`].
///
/// ```rust
/// use monotelemetry_poem::ScopedEndpoint;
/// use monotelemetry_poem::propagate;
/// use poem::Middleware;
/// use poem::Route;
///
/// let endpoint: ScopedEndpoint<_> = propagate().transform(Route::new());
/// ```
#[derive(Clone)]
pub struct ScopedEndpoint<E> {
    inner: E,
    local: Scope,
}

impl<E: Endpoint> Middleware<E> for Propagator {
    type Output = ScopedEndpoint<E>;

    fn transform(&self, inner: E) -> Self::Output {
        ScopedEndpoint {
            inner,
            local: self.local.clone(),
        }
    }
}

impl<E: Endpoint> Endpoint for ScopedEndpoint<E> {
    type Output = Response;

    async fn call(&self, request: Request) -> Result<Response> {
        let headers = request.headers();
        let values =
            |name: &'static str| headers.get_all(name).into_iter().map(HeaderValue::as_bytes);
        let trace = TraceContext::extract(values(TRACEPARENT), values(TRACESTATE));
        let mut scope = self.local.with_trace_context(trace);
        if let Ok(mut incoming) = Baggage::from_headers(values(BAGGAGE)) {
            let mut local = Baggage::from(scope.context());
            incoming.retain(|key, _| local.get(key).is_none());
            if !incoming.is_empty() {
                local.extend_from(&incoming);
                scope = scope.with_context(local.into());
            }
        }
        async {
            let response = self.inner.call(request).await?.into_response();
            let response: http::Response<_> = response.into();
            Ok(response
                .map(|body| ScopedBody::new(Scope::current(), body))
                .into())
        }
        .in_scope(scope)
        .await
    }
}
