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
use monotelemetry_core::Scope;
use monotelemetry_core::Scoped;
use monotelemetry_core::ScopedExt;
use monotelemetry_core::propagation;
use tower_layer::Layer;
use tower_service::Service;

mod body;
pub use self::body::ScopedBody;

/// Returns a configuration that propagates W3C Baggage and Trace Context.
///
/// ```rust
/// let middleware = monotelemetry_tower::propagate();
/// let incoming = middleware.server_layer();
/// let outgoing = middleware.client_layer();
/// ```
pub fn propagate() -> Propagator {
    Propagator::default()
}

/// Creates inbound or outbound middleware for trusted services.
///
/// ```rust
/// let layer = monotelemetry_tower::propagate().client_layer();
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
    /// let middleware = monotelemetry_tower::propagate().with_scope(base);
    /// ```
    pub fn with_scope(mut self, scope: Scope) -> Self {
        self.local = scope;
        self
    }

    /// Extracts Baggage and Trace Context into a fresh scope for each inbound request. Local fields
    /// take precedence.
    ///
    /// ```rust
    /// use monotelemetry_tower::propagate;
    /// use tower::ServiceBuilder;
    ///
    /// let services = ServiceBuilder::new().layer(propagate().server_layer());
    /// ```
    pub fn server_layer(&self) -> PropagationLayer {
        PropagationLayer {
            propagator: self.clone(),
            server: true,
        }
    }

    /// Injects missing headers from the calling scope. Install this layer before buffering or
    /// moving requests to another task.
    ///
    /// ```rust
    /// use monotelemetry_tower::propagate;
    /// use tower::ServiceBuilder;
    ///
    /// let services = ServiceBuilder::new().layer(propagate().client_layer());
    /// ```
    pub fn client_layer(&self) -> PropagationLayer {
        PropagationLayer {
            propagator: Self::default(),
            server: false,
        }
    }

    /// Merges missing Baggage fields into an outgoing request and preserves explicit trace headers.
    ///
    /// ```rust
    /// use http::Request;
    /// use monotelemetry_core::Scope;
    ///
    /// let _file = Scope::current().with("file_id", "F42").enter();
    /// let mut request = Request::new(());
    /// monotelemetry_tower::propagate().inject_request(&mut request);
    /// assert_eq!(request.headers()["baggage"], "file_id=F42");
    /// ```
    pub fn inject_request<B>(&self, request: &mut Request<B>) {
        self.inject(request.headers_mut(), &Scope::current());
    }

    fn extract(&self, headers: &HeaderMap) -> Scope {
        propagation::extract(&self.local, |name| {
            headers.get_all(name).into_iter().map(HeaderValue::as_bytes)
        })
    }

    fn inject(&self, headers: &mut HeaderMap, scope: &Scope) {
        let outgoing = propagation::inject(scope, |name| {
            headers.get_all(name).into_iter().map(HeaderValue::as_bytes)
        });
        for (name, value, sensitive) in outgoing.iter() {
            let mut value = HeaderValue::try_from(value).unwrap();
            value.set_sensitive(sensitive);
            headers.insert(name, value);
        }
    }
}

/// A server or client layer.
///
/// ```rust
/// use monotelemetry_tower::PropagationLayer;
/// use monotelemetry_tower::propagate;
///
/// let incoming: PropagationLayer = propagate().server_layer();
/// ```
#[derive(Clone)]
pub struct PropagationLayer {
    propagator: Propagator,
    server: bool,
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

/// A Tower service wrapped by a [`PropagationLayer`].
///
/// ```rust
/// use monotelemetry_tower::PropagationService;
/// use monotelemetry_tower::propagate;
/// use tower::Layer;
///
/// fn wrap<S>(service: S) -> PropagationService<S> {
///     propagate().client_layer().layer(service)
/// }
/// ```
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
        let scope = if self.layer.server {
            propagator.extract(request.headers())
        } else {
            let scope = Scope::current();
            propagator.inject(request.headers_mut(), &scope);
            scope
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
