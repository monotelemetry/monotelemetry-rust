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
use std::future::Ready;
use std::future::ready;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use actix_http::RequestHeadType;
use actix_http::body::MessageBody;
use actix_http::header::HeaderMap;
use actix_http::header::HeaderName;
use actix_http::header::HeaderValue;
use actix_web::dev::Service;
use actix_web::dev::ServiceRequest;
use actix_web::dev::ServiceResponse;
use actix_web::dev::Transform;
use awc::ConnectRequest;
use monotelemetry_core::Scope;
use monotelemetry_core::Scoped;
use monotelemetry_core::ScopedExt;

use crate::Propagator;
use crate::ScopedBody;
use crate::TraceParent;
use crate::baggage_headers;
use crate::trace_headers;

#[derive(Clone)]
pub struct Actix<S = (), L = ()> {
    inner: S,
    propagator: Propagator,
    local: L,
}

impl Propagator {
    pub fn actix_server(&self, local: Scope) -> Actix<(), Scope> {
        Actix {
            inner: (),
            propagator: self.clone(),
            local,
        }
    }

    pub fn actix_client(&self) -> awc::Client {
        awc::Client::builder()
            .disable_redirects()
            .wrap(Actix {
                inner: (),
                propagator: self.clone(),
                local: (),
            })
            .finish()
    }
}

impl<S, B> Transform<S, ServiceRequest> for Actix<(), Scope>
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>>,
    B: MessageBody,
{
    type Response = ServiceResponse<ScopedBody<B>>;
    type Error = S::Error;
    type InitError = ();
    type Transform = Actix<S, Scope>;
    type Future = Ready<Result<Self::Transform, Self::InitError>>;

    fn new_transform(&self, service: S) -> Self::Future {
        ready(Ok(Actix {
            inner: service,
            propagator: self.propagator.clone(),
            local: self.local.clone(),
        }))
    }
}

impl<S, B> Service<ServiceRequest> for Actix<S, Scope>
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>>,
    B: MessageBody,
{
    type Response = ServiceResponse<ScopedBody<B>>;
    type Error = S::Error;
    type Future = ActixResponseFuture<S::Future>;

    actix_web::dev::forward_ready!(inner);

    fn call(&self, req: ServiceRequest) -> Self::Future {
        let headers = req.headers();
        let (parent, state) = trace_headers(
            headers
                .get_all(TraceParent::HEADER)
                .map(|v| v.to_str().ok()),
            headers.get_all("tracestate").map(|v| v.to_str().ok()),
        );
        let scope = self.propagator.extract(
            &self.local,
            headers
                .get_all(baggage::HEADER_NAME)
                .filter_map(|v| v.to_str().ok()),
            parent,
            state.as_deref(),
        );
        let _guard = scope.enter();
        ActixResponseFuture {
            inner: self.inner.call(req).in_scope(scope.clone()),
            scope,
        }
    }
}

pin_project_lite::pin_project! {
    pub struct ActixResponseFuture<F> {
        #[pin]
        inner: Scoped<F>,
        scope: Scope,
    }
}

impl<F, B, E> Future for ActixResponseFuture<F>
where
    F: Future<Output = Result<ServiceResponse<B>, E>>,
{
    type Output = Result<ServiceResponse<ScopedBody<B>>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let response = ready!(this.inner.poll(cx))?;
        Poll::Ready(Ok(
            response.map_body(|_, body| ScopedBody::new(this.scope, body))
        ))
    }
}

impl<S: Service<ConnectRequest>> awc::middleware::Transform<S, ConnectRequest> for Actix {
    type Transform = Actix<S>;

    fn new_transform(self, service: S) -> Self::Transform {
        Actix {
            inner: service,
            propagator: self.propagator,
            local: (),
        }
    }
}

impl<S: Service<ConnectRequest>> Service<ConnectRequest> for Actix<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    actix_web::dev::forward_ready!(inner);

    fn call(&self, mut req: ConnectRequest) -> Self::Future {
        let (headers, frozen) = match &mut req {
            ConnectRequest::Client(RequestHeadType::Owned(head), ..)
            | ConnectRequest::Tunnel(head, _) => (head.headers_mut(), None),
            ConnectRequest::Client(RequestHeadType::Rc(head, extra), ..) => (
                extra.get_or_insert_with(HeaderMap::new),
                Some(head.headers()),
            ),
        };
        let outgoing = self.propagator.inject(&Scope::current());
        if let Some(baggage) = outgoing.baggage {
            let key = HeaderName::from_static(baggage::HEADER_NAME);
            if let Some(base) = frozen
                && !headers.contains_key(&key)
            {
                for value in base.get_all(&key) {
                    headers.append(key.clone(), value.clone());
                }
            }
            let existing = headers.get_all(&key).map(|v| v.to_str().ok());
            if let Some(baggage) = baggage_headers::additional(existing, baggage) {
                let mut value = HeaderValue::try_from(baggage).unwrap();
                value.set_sensitive(true);
                headers.append(key, value);
            }
        }
        if let Some(parent) = outgoing.traceparent
            && !headers.contains_key(TraceParent::HEADER)
            && !headers.contains_key("tracestate")
            && !frozen.is_some_and(|h| {
                h.contains_key(TraceParent::HEADER) || h.contains_key("tracestate")
            })
        {
            headers.insert(
                HeaderName::from_static(TraceParent::HEADER),
                HeaderValue::try_from(parent).unwrap(),
            );
            if let Some(state) = outgoing.tracestate {
                let mut value = HeaderValue::try_from(state).unwrap();
                value.set_sensitive(true);
                headers.insert(HeaderName::from_static("tracestate"), value);
            }
        }
        self.inner.call(req)
    }
}
