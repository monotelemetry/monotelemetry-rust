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

use http::Extensions;
use monotelemetry_core::Scope;
use reqwest_middleware::ClientWithMiddleware;
use reqwest_middleware::Middleware;
use reqwest_middleware::Next;
use reqwest_middleware::Result;
use reqwest_middleware::reqwest;
use reqwest_middleware::reqwest::Request;
use reqwest_middleware::reqwest::Response;
use reqwest_middleware::reqwest::redirect::Policy;

use crate::Propagator;

impl Propagator {
    pub fn reqwest_client(
        &self,
        builder: reqwest::ClientBuilder,
    ) -> std::result::Result<ClientWithMiddleware, reqwest::Error> {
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
        let client = builder.redirect(policy).build()?;
        Ok(reqwest_middleware::ClientBuilder::new(client)
            .with(Inject(self.clone()))
            .build())
    }
}

struct Inject(Propagator);

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl Middleware for Inject {
    async fn handle(
        &self,
        mut request: Request,
        extensions: &mut Extensions,
        next: Next<'_>,
    ) -> Result<Response> {
        self.0
            .inject_headers(request.headers_mut(), &Scope::current());
        next.run(request, extensions).await
    }
}
