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

use std::future::Future;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use http::Request;
use http::Response;
use http_body::Body;
use monotelemetry_core::Scope;
use monotelemetry_core::Scoped;
use monotelemetry_core::ScopedExt;
use tower_layer::Layer;
use tower_service::Service;

use crate::Propagator;
use crate::ScopedBody;

#[derive(Clone)]
pub struct PropagationLayer {
    propagator: Propagator,
    local: Option<Scope>,
}

impl Propagator {
    #[must_use = "Place the client layer before buffering or dispatch to another task."]
    pub fn client_layer(&self) -> PropagationLayer {
        PropagationLayer {
            propagator: self.clone(),
            local: None,
        }
    }

    pub fn server_layer(&self, local: Scope) -> PropagationLayer {
        PropagationLayer {
            propagator: self.clone(),
            local: Some(local),
        }
    }

    pub fn inject_request<B>(&self, request: &mut Request<B>) {
        self.inject_headers(request.headers_mut(), &Scope::current());
    }
}

impl<S> Layer<S> for PropagationLayer {
    type Service = PropagationService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        PropagationService {
            inner,
            layer: self.clone(),
        }
    }
}

#[derive(Clone)]
pub struct PropagationService<S> {
    inner: S,
    layer: PropagationLayer,
}

impl<S, B, R> Service<Request<B>> for PropagationService<S>
where
    S: Service<Request<B>, Response = Response<R>>,
    R: Body,
{
    type Response = Response<ScopedBody<R>>;
    type Error = S::Error;
    type Future = ResponseFuture<S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<B>) -> Self::Future {
        let propagator = &self.layer.propagator;
        let scope = match &self.layer.local {
            Some(local) => propagator.extract_headers(local, request.headers()),
            None => {
                let scope = Scope::current();
                propagator.inject_headers(request.headers_mut(), &scope);
                scope
            }
        };
        let _guard = scope.enter();
        ResponseFuture {
            inner: self.inner.call(request).in_scope(scope.clone()),
            scope,
        }
    }
}

pin_project_lite::pin_project! {
    pub struct ResponseFuture<F> {
        #[pin]
        inner: Scoped<F>,
        scope: Scope,
    }
}

impl<F, B, E> Future for ResponseFuture<F>
where
    F: Future<Output = Result<Response<B>, E>>,
{
    type Output = Result<Response<ScopedBody<B>>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let response = ready!(this.inner.poll(cx))?;
        Poll::Ready(Ok(response.map(|body| ScopedBody::new(this.scope, body))))
    }
}
