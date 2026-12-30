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

use baggage::Baggage;
use baggage::HEADER_NAME as BAGGAGE;
use http::Extensions;
use http::HeaderValue;
use monotelemetry_core::Scope;
use reqwest_middleware::ClientWithMiddleware;
use reqwest_middleware::Middleware;
use reqwest_middleware::Next;
use reqwest_middleware::Result;
use reqwest_middleware::reqwest;
use reqwest_middleware::reqwest::Request;
use reqwest_middleware::reqwest::Response;
use reqwest_middleware::reqwest::redirect::Policy;
use tracecontext::TRACEPARENT;
use tracecontext::TRACESTATE;
use tracecontext::TraceContext;

/// Configures a reqwest client to propagate W3C Baggage and Trace Context.
///
/// ```rust
/// use monotelemetry_reqwest::propagate;
///
/// let builder = reqwest::Client::builder().timeout(std::time::Duration::from_secs(5));
/// let client = propagate(builder).build()?;
/// # Ok::<(), reqwest::Error>(())
/// ```
pub fn propagate(builder: reqwest::ClientBuilder) -> ClientBuilder {
    ClientBuilder { builder }
}

/// A reqwest client builder with scope propagation.
///
/// ```rust
/// let builder = monotelemetry_reqwest::propagate(reqwest::Client::builder());
/// let client = builder.build()?;
/// # Ok::<(), reqwest::Error>(())
/// ```
pub struct ClientBuilder {
    builder: reqwest::ClientBuilder,
}

impl ClientBuilder {
    /// Builds a client that only follows same-origin redirects. This replaces the builder’s
    /// redirect policy.
    ///
    /// # Errors
    ///
    /// Returns the reqwest error if client initialization fails.
    ///
    /// ```rust
    /// let client = monotelemetry_reqwest::propagate(reqwest::Client::builder()).build()?;
    /// let request = client.get("https://files.internal/uploads");
    /// # Ok::<(), reqwest::Error>(())
    /// ```
    pub fn build(self) -> std::result::Result<ClientWithMiddleware, reqwest::Error> {
        let policy = Policy::custom(|attempt| {
            if attempt
                .previous()
                .first()
                .is_some_and(|url| url.origin() == attempt.url().origin())
            {
                Policy::default().redirect(attempt)
            } else {
                attempt.stop()
            }
        });
        let client = self.builder.redirect(policy).build()?;
        Ok(reqwest_middleware::ClientBuilder::new(client)
            .with(Inject)
            .build())
    }
}

struct Inject;

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl Middleware for Inject {
    async fn handle(
        &self,
        mut request: Request,
        extensions: &mut Extensions,
        next: Next<'_>,
    ) -> Result<Response> {
        {
            let scope = Scope::current();
            let headers = request.headers_mut();
            let baggage = merge_baggage(
                Baggage::from(scope.context()),
                headers
                    .get_all(BAGGAGE)
                    .into_iter()
                    .map(|value| value.as_bytes()),
            );
            let trace = scope.trace_context().filter(|_| {
                !headers.contains_key(TRACEPARENT) && !headers.contains_key(TRACESTATE)
            });
            for (name, raw, sensitive) in [
                (BAGGAGE, baggage.as_deref(), true),
                (TRACEPARENT, trace.map(TraceContext::traceparent), false),
                (TRACESTATE, trace.and_then(TraceContext::tracestate), true),
            ] {
                if let Some(raw) = raw {
                    let mut value = HeaderValue::try_from(raw).unwrap();
                    value.set_sensitive(sensitive);
                    headers.insert(name, value);
                }
            }
        }
        next.run(request, extensions).await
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
