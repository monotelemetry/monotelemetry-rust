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

use actix_http::RequestHeadType;
use actix_http::header::HeaderMap;
use actix_http::header::HeaderName;
use actix_http::header::HeaderValue;
use actix_service::Service;
use awc::ConnectRequest;
use baggage::Baggage;
use baggage::HEADER_NAME as BAGGAGE;
use monotelemetry_core::Scope;
use monotelemetry_core::propagation;
use tracecontext::TRACEPARENT;
use tracecontext::TRACESTATE;
use tracecontext::TraceContext;

pub fn build() -> awc::Client {
    awc::Client::builder()
        .disable_redirects()
        .wrap(Inject { inner: () })
        .finish()
}

struct Inject<S = ()> {
    inner: S,
}

impl<S: Service<ConnectRequest>> awc::middleware::Transform<S, ConnectRequest> for Inject {
    type Transform = Inject<S>;

    fn new_transform(self, service: S) -> Self::Transform {
        Inject { inner: service }
    }
}

impl<S: Service<ConnectRequest>> Service<ConnectRequest> for Inject<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    actix_service::forward_ready!(inner);

    fn call(&self, mut req: ConnectRequest) -> Self::Future {
        let (headers, frozen) = match &mut req {
            ConnectRequest::Client(RequestHeadType::Owned(head), ..)
            | ConnectRequest::Tunnel(head, _) => (head.headers_mut(), None),
            ConnectRequest::Client(RequestHeadType::Rc(head, extra), ..) => (
                extra.get_or_insert_with(HeaderMap::new),
                Some(head.headers()),
            ),
        };
        let scope = Scope::current();
        let existing = |name: &'static str| {
            let source = frozen
                .filter(|_| !headers.contains_key(name))
                .unwrap_or(headers);
            source.get_all(name)
        };
        let baggage = merge_baggage(
            Baggage::from(scope.context()),
            existing(BAGGAGE).map(|value| value.as_bytes()),
        );
        let trace = propagation::trace_context(&scope).filter(|_| {
            existing(TRACEPARENT).next().is_none() && existing(TRACESTATE).next().is_none()
        });
        for (name, raw, sensitive) in [
            (BAGGAGE, baggage.as_deref(), true),
            (TRACEPARENT, trace.map(TraceContext::traceparent), false),
            (TRACESTATE, trace.and_then(TraceContext::tracestate), true),
        ] {
            if let Some(raw) = raw {
                let mut value = HeaderValue::try_from(raw).unwrap();
                value.set_sensitive(sensitive);
                headers.insert(HeaderName::from_static(name), value);
            }
        }
        self.inner.call(req)
    }
}

fn merge_baggage<'a>(mut local: Baggage, fields: impl Iterator<Item = &'a [u8]>) -> Option<String> {
    let mut header = String::new();
    let mut multiple = false;
    for field in fields.filter(|field| !field.is_empty()) {
        if !header.is_empty() {
            header.push(',');
            multiple = true;
        }
        if header.len() + field.len() > baggage::MAX_BYTES
            || !field.iter().all(|byte| matches!(byte, b'\t' | b' '..=b'~'))
        {
            return None;
        }
        header.push_str(str::from_utf8(field).ok()?);
    }
    let existing = Baggage::from_header(&header).ok()?;
    local.retain(|key, _| {
        existing.get(key).is_none()
            && key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
    });
    if local.is_empty() {
        return multiple.then_some(header);
    }
    if !header.is_empty() {
        if header.split(',').count() + local.len() > baggage::MAX_MEMBERS {
            return None;
        }
        header.push(',');
    }
    header.push_str(&local.to_header().ok()?);
    (header.len() <= baggage::MAX_BYTES).then_some(header)
}
