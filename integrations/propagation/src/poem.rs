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

use monotelemetry_core::Scope;
use monotelemetry_core::ScopedExt;
use poem::Endpoint;
use poem::IntoResponse;
use poem::Middleware;
use poem::Request;
use poem::Response;
use poem::Result;

use crate::Propagator;
use crate::ScopedBody;

#[derive(Clone)]
pub struct Poem<E = ()> {
    inner: E,
    propagator: Propagator,
    local: Scope,
}

impl Propagator {
    pub fn poem_server(&self, local: Scope) -> Poem {
        Poem {
            inner: (),
            propagator: self.clone(),
            local,
        }
    }
}

impl<E: Endpoint> Middleware<E> for Poem {
    type Output = Poem<E>;

    fn transform(&self, inner: E) -> Self::Output {
        Poem {
            inner,
            propagator: self.propagator.clone(),
            local: self.local.clone(),
        }
    }
}

impl<E: Endpoint> Endpoint for Poem<E> {
    type Output = Response;

    async fn call(&self, request: Request) -> Result<Response> {
        let scope = self
            .propagator
            .extract_headers(&self.local, request.headers());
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
