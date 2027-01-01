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

use http::HeaderValue;
use http::Request;
use http::Response;
use http_body::Body;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::propagation;
use monotelemetry::scope::Scoped;
use tower_layer::Layer;
use tower_service::Service;

mod body;
pub use self::body::ScopedBody;

/// Adds missing Baggage fields to the current scope for each inbound request.
/// Local fields take precedence. Incoming trace headers replace the inherited trace.
///
/// ```rust
/// use tower::ServiceBuilder;
///
/// let services = ServiceBuilder::new().layer(monotelemetry_tower::server_layer());
/// ```
pub fn server_layer() -> ServerLayer {
    ServerLayer
}

/// Injects missing headers from the calling scope before dispatch. Place this layer before
/// buffering or moving requests to another task. The response keeps its original type.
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
    let headers = request.headers_mut();
    for (name, raw) in propagation::inject(&Scope::current(), |name| {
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
#[derive(Clone, Copy)]
pub struct ServerLayer;

impl<S> Layer<S> for ServerLayer {
    type Service = ServerService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ServerService { inner }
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
    type Service = ClientService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ClientService { inner }
    }
}

/// A client service that injects headers and returns the inner future unchanged.
///
/// ```rust
/// use monotelemetry_tower::ClientService;
/// use monotelemetry_tower::client_layer;
/// use tower::Layer;
///
/// fn wrap<S>(service: S) -> ClientService<S> {
///     client_layer().layer(service)
/// }
/// ```
#[derive(Clone)]
pub struct ClientService<S> {
    inner: S,
}

impl<S, B> Service<Request<B>> for ClientService<S>
where
    S: Service<Request<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<B>) -> Self::Future {
        inject_request(&mut request);
        self.inner.call(request)
    }
}

/// An inbound service that scopes the handler and response body to the request.
///
/// ```rust
/// use monotelemetry_tower::ServerService;
/// use monotelemetry_tower::server_layer;
/// use tower::Layer;
///
/// fn wrap<S>(service: S) -> ServerService<S> {
///     server_layer().layer(service)
/// }
/// ```
#[derive(Clone)]
pub struct ServerService<S> {
    inner: S,
}

impl<S, B, R> Service<Request<B>> for ServerService<S>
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

    fn call(&mut self, request: Request<B>) -> Self::Future {
        let headers = request.headers();
        let scope = propagation::receive(&Scope::current(), |name| {
            headers.get_all(name).into_iter().map(HeaderValue::as_bytes)
        });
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
