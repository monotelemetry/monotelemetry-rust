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

use std::future::Ready;
use std::future::ready;

use actix_http::RequestHeadType;
use actix_http::header::HeaderMap;
use actix_http::header::HeaderName;
use actix_http::header::HeaderValue;
use actix_web::dev::Service;
use actix_web::dev::ServiceRequest;
use actix_web::dev::Transform;
use awc::ConnectRequest;
use monotelemetry::InScope;
use monotelemetry::Scope;
use monotelemetry::Scoped;

use crate::Baggage;
use crate::Propagator;
use crate::TraceParent;
use crate::additional_baggage;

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

    pub fn actix_client(&self) -> Actix {
        Actix {
            inner: (),
            propagator: self.clone(),
            local: (),
        }
    }
}

impl<S> Transform<S, ServiceRequest> for Actix<(), Scope>
where
    S: Service<ServiceRequest>,
{
    type Response = S::Response;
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

impl<S> Service<ServiceRequest> for Actix<S, Scope>
where
    S: Service<ServiceRequest>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Scoped<S::Future>;

    actix_web::dev::forward_ready!(inner);

    fn call(&self, req: ServiceRequest) -> Self::Future {
        let headers = req.headers();
        let incoming = self.propagator.extract(
            self.local.context(),
            headers
                .get_all(Baggage::BAGGAGE_HEADER)
                .filter_map(|v| v.to_str().ok()),
            headers
                .get(TraceParent::HEADER)
                .and_then(|v| v.to_str().ok()),
        );
        self.local
            .with_context(incoming)
            .run(|| self.inner.call(req).in_scope())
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
        let outgoing = self.propagator.inject(Scope::current().context());
        if let Some(baggage) = outgoing.baggage {
            let key = HeaderName::from_static(Baggage::BAGGAGE_HEADER);
            if let Some(base) = frozen
                && !headers.contains_key(&key)
            {
                for value in base.get_all(&key) {
                    headers.append(key.clone(), value.clone());
                }
            }
            let existing = headers.get_all(&key).map(|v| v.to_str().ok());
            if let Some(baggage) = additional_baggage(existing, baggage) {
                let mut value = HeaderValue::try_from(baggage).unwrap();
                value.set_sensitive(true);
                headers.append(key, value);
            }
        }
        if let Some(parent) = outgoing.traceparent
            && !headers.contains_key(TraceParent::HEADER)
            && !frozen.is_some_and(|h| h.contains_key(TraceParent::HEADER))
        {
            headers.insert(
                HeaderName::from_static(TraceParent::HEADER),
                HeaderValue::try_from(parent).unwrap(),
            );
        }
        self.inner.call(req)
    }
}
