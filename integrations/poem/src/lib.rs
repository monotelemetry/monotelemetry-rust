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

//! Request scope propagation for Poem endpoints.
//!
//! Install this middleware only on trusted routes or clients.

use http::HeaderValue;
use monotelemetry_core::Scope;
use monotelemetry_core::ScopedExt;
use monotelemetry_core::propagation;
use poem::Endpoint;
use poem::IntoResponse;
use poem::Middleware;
use poem::Request;
use poem::Response;
use poem::Result;

use crate::body::ScopedBody;

mod body;

/// Returns a configuration that propagates W3C Baggage and Trace Context.
pub fn propagate() -> Propagator {
    Propagator::default()
}

/// Scope propagation settings.
#[derive(Clone, Default)]
pub struct Propagator {
    local: Scope,
}

impl Propagator {
    /// Sets the base scope for each inbound request. The default is an empty scope.
    pub fn with_scope(mut self, scope: Scope) -> Self {
        self.local = scope;
        self
    }
}

/// An endpoint wrapped by [`Propagator`].
#[derive(Clone)]
pub struct ScopedEndpoint<E> {
    inner: E,
    propagator: Propagator,
}

impl<E: Endpoint> Middleware<E> for Propagator {
    type Output = ScopedEndpoint<E>;

    fn transform(&self, inner: E) -> Self::Output {
        ScopedEndpoint {
            inner,
            propagator: self.clone(),
        }
    }
}

impl<E: Endpoint> Endpoint for ScopedEndpoint<E> {
    type Output = Response;

    async fn call(&self, request: Request) -> Result<Response> {
        let headers = request.headers();
        let scope = propagation::extract(&self.propagator.local, |name| {
            headers.get_all(name).into_iter().map(HeaderValue::as_bytes)
        });
        async {
            let response = self.inner.call(request).await?.into_response();
            let response: http::Response<_> = response.into();
            Ok(response
                .map(|body| ScopedBody::new(&Scope::current(), body))
                .into())
        }
        .in_scope(scope)
        .await
    }
}
