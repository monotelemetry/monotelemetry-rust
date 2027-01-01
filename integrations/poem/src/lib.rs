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

use http::HeaderValue;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::propagation;
use poem::Endpoint;
use poem::IntoResponse;
use poem::Middleware;
use poem::Request;
use poem::Response;
use poem::Result;

use crate::body::ScopedBody;

mod body;

/// Adds missing Baggage fields to the current scope for each inbound request.
/// Local fields take precedence. Incoming trace headers replace the inherited trace.
///
/// ```rust
/// use poem::EndpointExt;
/// use poem::Route;
///
/// let internal = Route::new().with(monotelemetry_poem::server());
/// ```
pub fn server() -> Propagator {
    Propagator
}

/// Poem middleware that extracts incoming context for each request.
///
/// ```rust
/// use monotelemetry_poem::Propagator;
/// use monotelemetry_poem::server;
/// let middleware: Propagator = server();
/// ```
#[derive(Clone, Copy, Default)]
pub struct Propagator;

/// An endpoint wrapped by [`Propagator`].
///
/// ```rust
/// use monotelemetry_poem::ScopedEndpoint;
/// use monotelemetry_poem::server;
/// use poem::Middleware;
/// use poem::Route;
///
/// let endpoint: ScopedEndpoint<_> = server().transform(Route::new());
/// ```
#[derive(Clone)]
pub struct ScopedEndpoint<E> {
    inner: E,
}

impl<E: Endpoint> Middleware<E> for Propagator {
    type Output = ScopedEndpoint<E>;

    fn transform(&self, inner: E) -> Self::Output {
        ScopedEndpoint { inner }
    }
}

impl<E: Endpoint> Endpoint for ScopedEndpoint<E> {
    type Output = Response;

    async fn call(&self, request: Request) -> Result<Response> {
        let headers = request.headers();
        let values =
            |name: &'static str| headers.get_all(name).into_iter().map(HeaderValue::as_bytes);
        let scope = propagation::receive(&Scope::current(), values);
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
