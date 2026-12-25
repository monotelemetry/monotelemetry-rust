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
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use baggage::HEADER_NAME;
use http::HeaderMap;
use http::HeaderValue;
use http::Request;
use http::Response;
use http_body::Body;
use http_body::Frame;
use http_body::SizeHint;
use monotelemetry::InScope;
use monotelemetry::Scope;
use monotelemetry::Scoped;
use tower_layer::Layer;
use tower_service::Service;

use crate::Baggage;
use crate::Propagator;
use crate::TraceParent;

#[derive(Clone)]
pub struct PropagationLayer {
    propagator: Arc<Propagator>,
    local: Option<Scope>,
}

impl Propagator {
    #[must_use = "Place the client layer before buffering or dispatch to another task."]
    pub fn client_layer(&self) -> PropagationLayer {
        PropagationLayer {
            propagator: Arc::new(self.clone()),
            local: None,
        }
    }

    pub fn server_layer(&self, local: Scope) -> PropagationLayer {
        PropagationLayer {
            propagator: Arc::new(self.clone()),
            local: Some(local),
        }
    }

    pub fn inject_request<B>(&self, request: &mut Request<B>) {
        self.inject_headers(request.headers_mut(), Scope::current().context());
    }

    fn inject_headers(&self, headers: &mut HeaderMap, context: &Baggage) {
        let outgoing = self.inject_with_existing(
            context,
            headers.get_all(HEADER_NAME).iter().map(|v| v.to_str().ok()),
        );
        if let Some(baggage) = outgoing.baggage {
            let mut header = HeaderValue::try_from(baggage).unwrap();
            header.set_sensitive(true);
            headers.append(HEADER_NAME, header);
        }
        if let Some(parent) = outgoing.traceparent {
            headers
                .entry(TraceParent::HEADER)
                .or_insert(HeaderValue::try_from(parent).unwrap());
        }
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
            Some(local) => {
                let headers = request.headers();
                let incoming = propagator.extract(
                    local.context(),
                    headers
                        .get_all(HEADER_NAME)
                        .iter()
                        .filter_map(|v| v.to_str().ok()),
                    headers
                        .get(TraceParent::HEADER)
                        .and_then(|v| v.to_str().ok()),
                );
                local.with_context(incoming)
            }
            None => {
                let scope = Scope::current();
                propagator.inject_headers(request.headers_mut(), scope.context());
                scope
            }
        };
        ResponseFuture {
            inner: scope.run(|| self.inner.call(request).in_scope()),
        }
    }
}

pin_project_lite::pin_project! {
    pub struct ResponseFuture<F> {
        #[pin]
        inner: Scoped<F>,
    }
}

impl<F, B, E> Future for ResponseFuture<F>
where
    F: Future<Output = Result<Response<B>, E>>,
{
    type Output = Result<Response<ScopedBody<B>>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let response = ready!(this.inner.as_mut().poll(cx))?;
        Poll::Ready(Ok(response.map(|body| ScopedBody {
            scope: this.inner.scope().clone(),
            inner: Some(body),
        })))
    }
}

pin_project_lite::pin_project! {
    pub struct ScopedBody<B> {
        scope: Scope,
        #[pin]
        inner: Option<B>,
    }

    impl<B> PinnedDrop for ScopedBody<B> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            this.scope.run(|| this.inner.set(None));
        }
    }
}

impl<B: Body> Body for ScopedBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.project();
        this.scope
            .run(|| this.inner.as_pin_mut().unwrap().poll_frame(cx))
    }

    fn is_end_stream(&self) -> bool {
        self.scope
            .run(|| self.inner.as_ref().unwrap().is_end_stream())
    }

    fn size_hint(&self) -> SizeHint {
        self.scope.run(|| self.inner.as_ref().unwrap().size_hint())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_baggage_retains_values_and_properties() {
        let prop = Propagator::new(["post_id", "user_id", "a", "b", "c"]);
        let mut headers = HeaderMap::new();
        headers.append("baggage", HeaderValue::from_static("app=web;v=1"));
        headers.append("baggage", HeaderValue::from_static("user_id = U7"));
        prop.inject_headers(
            &mut headers,
            &Baggage::from_header("post_id=P42,user_id=U2"),
        );
        prop.inject_headers(&mut headers, &Baggage::from_header("post_id=P42"));
        let values: Vec<_> = headers.get_all("baggage").iter().collect();
        assert_eq!(values, ["app=web;v=1", "user_id = U7", "post_id=P42"]);
        assert!(values[2].is_sensitive());
    }

    #[test]
    fn baggage_limits_apply_across_header_lines() {
        let prop = Propagator::new(["post_id", "user_id", "a", "b", "c"]);
        let mut headers = HeaderMap::new();
        let existing = (1..baggage::MAX_MEMBERS)
            .map(|i| format!("k{i}=v"))
            .collect::<Vec<_>>()
            .join(",");
        headers.append("baggage", existing.try_into().unwrap());
        prop.inject_headers(&mut headers, &Baggage::from_header("a=1,b=2"));
        assert_eq!(
            headers.get_all("baggage").iter().next_back().unwrap(),
            "a=1"
        );
        prop.inject_headers(&mut headers, &Baggage::from_header("c=3"));
        assert_eq!(headers.len(), 2);

        let existing = format!("k={}", "a".repeat(baggage::MAX_BYTES - 6));
        headers.insert("baggage", existing.try_into().unwrap());
        prop.inject_headers(&mut headers, &Baggage::from_header("a=12,b=2"));
        assert_eq!(
            headers.get_all("baggage").iter().next_back().unwrap(),
            "b=2"
        );
        prop.inject_headers(&mut headers, &Baggage::from_header("c=3"));
        assert_eq!(headers.len(), 2);

        headers.insert("baggage", HeaderValue::from_static("a=0"));
        let context =
            Baggage::from_header(&format!("a=1;p={}", "x".repeat(baggage::MAX_BYTES - 9)))
                .with("b", "2");
        prop.inject_headers(&mut headers, &context);
        let values: Vec<_> = headers.get_all("baggage").iter().collect();
        assert_eq!(values, ["a=0", "b=2"]);
    }
}
