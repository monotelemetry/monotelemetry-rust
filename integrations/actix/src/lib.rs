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
#![cfg_attr(feature = "actix-web", doc = include_str!("../README.md"))]
#![cfg_attr(
    not(feature = "actix-web"),
    doc = "W3C propagation for trusted Actix services. Enable `awc` for clients or `actix-web` for servers."
)]

#[cfg(feature = "actix-web")]
use monotelemetry::Scope;

#[cfg(feature = "actix-web")]
mod server;
#[cfg(feature = "actix-web")]
pub use self::server::Actix;
#[cfg(feature = "actix-web")]
pub use self::server::ActixResponseFuture;
#[cfg(feature = "actix-web")]
pub use self::server::ScopedBody;

#[cfg(feature = "awc")]
mod client;
#[cfg(feature = "awc")]
pub use self::client::ClientPropagation;

#[cfg(feature = "actix-web")]
/// Extracts W3C Baggage and Trace Context for each inbound request.
///
/// ```rust
/// let middleware = monotelemetry_actix::server();
/// ```
pub fn server() -> Propagator {
    Propagator::default()
}

#[cfg(feature = "actix-web")]
/// Actix middleware for trusted routes.
///
/// ```rust
/// use monotelemetry_actix::Propagator;
/// use monotelemetry_actix::server;
///
/// let middleware: Propagator = server();
/// ```
#[derive(Clone, Default)]
pub struct Propagator {
    local: Option<Scope>,
}

#[cfg(feature = "actix-web")]
impl Propagator {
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
    /// let middleware = monotelemetry_actix::server().with_scope(base);
    /// ```
    pub fn with_scope(mut self, scope: Scope) -> Self {
        self.local = Some(scope);
        self
    }
}

/// Builds an awc client with automatic redirects disabled. Call this inside the Actix worker
/// that will use the client.
///
/// ```rust
/// async fn fetch() {
///     let client = monotelemetry_actix::client();
///     let request = client.get("https://files.internal/uploads");
/// }
/// ```
#[cfg(feature = "awc")]
pub fn client() -> awc::Client {
    awc::Client::builder()
        .disable_redirects()
        .wrap(ClientPropagation::default())
        .finish()
}
