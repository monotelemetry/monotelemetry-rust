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

use std::future::Future;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use http::HeaderMap;
use http::HeaderValue;
use http::Request;
use http::Response;
use http_body::Body;
use monotelemetry::Context as EventContext;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::propagation;
use monotelemetry::scope::Scoped;
use tower_layer::Layer;
use tower_service::Service;

mod body;
pub use self::body::ScopedBody;

/// Extracts Baggage and Trace Context into a fresh scope for each inbound request. Local fields
/// on the base scope take precedence over incoming values.
///
/// ```rust
/// use tower::ServiceBuilder;
///
/// let services = ServiceBuilder::new().layer(monotelemetry_tower::server_layer());
/// ```
pub fn server_layer() -> ServerLayer {
    ServerLayer { base: None }
}

/// Injects missing headers from the calling scope. Install this layer before buffering or
/// moving requests to another task.
///
/// ```rust
/// use tower::ServiceBuilder;
///
/// let services = ServiceBuilder::new().layer(monotelemetry_tower::client_layer());
/// ```
pub fn client_layer() -> ClientLayer {
    ClientLayer
}

/// Merges missing Baggage fields into an outgoing request and preserves explicit trace headers.
///
/// ```rust
/// use http::Request;
/// use monotelemetry::Context;
///
/// let _file = Context::current().with("file_id", "F42").bind();
/// let mut request = Request::new(());
/// monotelemetry_tower::inject_request(&mut request);
/// assert_eq!(request.headers()["baggage"], "file_id=F42");
/// ```
pub fn inject_request<B>(request: &mut Request<B>) {
    inject(&Scope::current(), request.headers_mut());
}

fn inject(scope: &Scope, headers: &mut HeaderMap) {
    for (name, raw) in propagation::inject(scope, |name| {
        headers.get_all(name).into_iter().map(HeaderValue::as_bytes)
    }) {
        let mut value = HeaderValue::try_from(raw.as_ref()).unwrap();
        value.set_sensitive(name != "traceparent");
        headers.insert(name, value);
    }
}

/// Inbound context propagation for trusted services.
///
/// ```rust
/// let inbound: monotelemetry_tower::ServerLayer = monotelemetry_tower::server_layer();
/// ```
#[derive(Clone)]
pub struct ServerLayer {
    base: Option<Scope>,
}

impl ServerLayer {
    /// Sets a complete base scope for inbound requests. Its local context values take precedence
    /// over incoming fields. By default, requests start with fresh IDs and keep other bindings.
    ///
    /// ```rust
    /// use monotelemetry::Context;
    /// use monotelemetry::Scope;
    ///
    /// let base = Context::default()
    ///     .with("region", "eu")
    ///     .attach(&Scope::default());
    /// let layer = monotelemetry_tower::server_layer().with_scope(base);
    /// ```
    pub fn with_scope(self, scope: Scope) -> Self {
        Self { base: Some(scope) }
    }
}

impl<S> Layer<S> for ServerLayer {
    type Service = PropagationService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        PropagationService {
            inner,
            server: Some(self.clone()),
        }
    }
}

/// Outbound context propagation for trusted destinations.
///
/// ```rust
/// let outbound: monotelemetry_tower::ClientLayer = monotelemetry_tower::client_layer();
/// ```
#[derive(Clone, Copy)]
pub struct ClientLayer;

impl<S> Layer<S> for ClientLayer {
    type Service = PropagationService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        PropagationService {
            inner,
            server: None,
        }
    }
}

/// A Tower service wrapped by [`server_layer`] or [`client_layer`].
///
/// ```rust
/// use monotelemetry_tower::PropagationService;
/// use tower::Layer;
///
/// fn wrap<S>(service: S) -> PropagationService<S> {
///     monotelemetry_tower::client_layer().layer(service)
/// }
/// ```
#[derive(Clone)]
pub struct PropagationService<S> {
    inner: S,
    server: Option<ServerLayer>,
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
        let scope = match &self.server {
            Some(server) => {
                let headers = request.headers();
                let values = |name: &'static str| {
                    headers.get_all(name).into_iter().map(HeaderValue::as_bytes)
                };
                let base = server
                    .base
                    .clone()
                    .unwrap_or_else(|| EventContext::default().attach(&Scope::current()));
                propagation::receive(&base, values)
            }
            None => {
                let scope = Scope::current();
                inject(&scope, request.headers_mut());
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
    /// A response future bound to a request scope.
    ///
    /// ```rust
    /// use monotelemetry_tower::ResponseFuture;
    ///
    /// async fn response<F, T>(pending: ResponseFuture<F>) -> T
    /// where
    ///     ResponseFuture<F>: Future<Output = T>,
    /// {
    ///     pending.await
    /// }
    /// ```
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
