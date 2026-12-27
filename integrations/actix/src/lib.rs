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

//! Request scope propagation for Actix Web and the optional `awc` client.
//!
//! Install this middleware only on trusted routes or clients.

#[cfg(feature = "actix-web")]
use monotelemetry_core::Scope;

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

/// Returns a configuration that propagates W3C Baggage and Trace Context.
pub fn propagate() -> Propagator {
    Propagator::default()
}

/// Scope propagation settings.
#[derive(Clone, Default)]
pub struct Propagator {
    #[cfg(feature = "actix-web")]
    local: Scope,
}

impl Propagator {
    #[cfg(feature = "actix-web")]
    /// Sets the base scope for each inbound request. The default is an empty scope.
    pub fn with_scope(mut self, scope: Scope) -> Self {
        self.local = scope;
        self
    }

    /// Builds an awc client with automatic redirects disabled.
    #[cfg(feature = "awc")]
    pub fn client(&self) -> awc::Client {
        client::build()
    }
}
