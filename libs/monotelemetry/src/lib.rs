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

//! Record events and carry shared IDs through related work.
//!
//! An [`Emitter`] supplies the source fields and delivers events to one or more
//! [sinks](Sink). A [`Scope`] keeps the active [`Context`] and can select a local
//! emitter. The fields passed to [`event!`] describe just that occurrence.
//!
//! ```rust
//! use monotelemetry::Scope;
//! use monotelemetry::sink::TerminalSink;
//!
//! monotelemetry::init("uploads", TerminalSink::new())?;
//! let _file = Scope::current().with("file_id", "F42").enter();
//! monotelemetry::event!("file.uploaded", size_bytes = 4096);
//! monotelemetry::event!("file.indexed", page_count = 3);
//! # Ok::<(), monotelemetry::emitter::SetGlobalEmitterError>(())
//! ```
//!
//! Use [`ScopedExt`] to carry a scope into a new task. For a buffered destination,
//! keep the emitter returned by [`init`] and call [`Emitter::shutdown`] after the
//! last producer finishes. The `blocking` feature also provides synchronous
//! flush and shutdown methods. The `aggregate` feature provides `aggregate::Sharded`
//! for local updates and `aggregate::Tracker` for cumulative snapshots.
//!
//! The [Rust guide](https://monotelemetry.io/docs/sdk/rust) covers middleware,
//! database sinks and OpenTelemetry export.

#[cfg(feature = "aggregate")]
pub use monotelemetry_aggregate as aggregate;
pub use monotelemetry_core::Context;
pub use monotelemetry_core::Event;
pub use monotelemetry_core::Scope;
pub use monotelemetry_core::ScopedExt;
pub use monotelemetry_macros::event;
pub use monotelemetry_macros::scope;

/// Building and installing an [`Emitter`].
pub mod emitter {
    pub use monotelemetry_core::SetGlobalEmitterError;

    pub use crate::pipeline::EmitterBuilder;
}

/// The fields that make up an [`Event`].
pub mod event {
    pub use monotelemetry_core::Body;
    pub use monotelemetry_core::Source;
}

/// Scope guards, scoped futures and incoming trace context.
pub mod scope {
    pub use monotelemetry_core::ScopeGuard;
    pub use monotelemetry_core::Scoped;
    pub use monotelemetry_core::TraceContext;
}

pub mod sink;

mod delivery;
pub use self::delivery::Sink;

mod pipeline;
pub use self::pipeline::Emitter;

mod diagnostic;
mod input;

#[doc(hidden)]
pub mod __private {
    pub type Callsite = std::sync::OnceLock<(serde_json::Value, serde_json::Value)>;

    pub use crate::diagnostic::warn;
    pub use crate::diagnostic::warn_with_detail;
    pub use crate::input::Input;
    pub use crate::input::to_json;
}

/// Installs the process default and sets `source.service`. Keep the returned
/// emitter to finish buffered writes at shutdown. For additional source fields
/// or local routing use [`Emitter::builder`].
///
/// # Errors
///
/// Returns [`emitter::SetGlobalEmitterError`] if a default is already installed.
///
/// ```rust
/// use monotelemetry::sink::TerminalSink;
///
/// monotelemetry::init("uploads", TerminalSink::new())?;
/// monotelemetry::event!("file.uploaded", size_bytes = 4096);
/// # Ok::<(), monotelemetry::emitter::SetGlobalEmitterError>(())
/// ```
pub fn init(service: &str, sink: impl Sink) -> Result<Emitter, emitter::SetGlobalEmitterError> {
    let emitter = Emitter::builder()
        .source("service", service)
        .sink(sink)
        .build();
    emitter.install()?;
    Ok(emitter)
}
