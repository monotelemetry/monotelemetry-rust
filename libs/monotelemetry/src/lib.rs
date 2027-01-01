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

#![deny(missing_docs)]
#![forbid(unsafe_code)]

//! Record events and carry shared IDs through related work.
//!
//! An [`Emitter`] supplies the source fields and delivers events to one or more
//! [sinks](Sink). Bind a [`Context`] to share IDs. A [`Scope`] captures all
//! bindings, including the local emitter and keys from other libraries.
//!
//! ```rust
//! use monotelemetry::Context;
//! use monotelemetry::sink::TerminalSink;
//!
//! monotelemetry::init("uploads", TerminalSink::new())?;
//! let _file = Context::current().with("file_id", "F42").bind();
//! monotelemetry::event!("file.uploaded", size_bytes = 4096);
//! monotelemetry::event!("file.indexed", pages = 3);
//! # Ok::<(), monotelemetry::emitter::SetGlobalEmitterError>(())
//! ```
//!
//! Use [`ScopedExt`] to carry a scope into a new task. For a buffered destination,
//! keep the emitter returned by [`init`] and call [`Emitter::shutdown`] after the
//! last producer finishes.
//!
//! The [Rust guide](https://monotelemetry.io/docs/sdk/rust) covers middleware,
//! database sinks and OpenTelemetry export.

pub use monotelemetry_core::Context;
pub use monotelemetry_core::Event;
pub use monotelemetry_core::Scope;
pub use monotelemetry_core::ScopedExt;
pub use monotelemetry_macros::event;
pub use monotelemetry_macros::scope;

/// Building and installing an [`Emitter`].
pub mod emitter {
    pub use crate::pipeline::EmitterBuilder;
    pub use crate::pipeline::SetGlobalEmitterError;
}

/// The fields that make up an [`Event`].
pub mod event {
    pub use monotelemetry_core::event::Array;
    pub use monotelemetry_core::event::Body;
    pub use monotelemetry_core::event::Number;
    pub use monotelemetry_core::event::Object;
    pub use monotelemetry_core::event::Source;
    pub use monotelemetry_core::event::Text;
    pub use monotelemetry_core::event::Value;

    pub use crate::input::capture;
}

/// Bindings, guards and scoped futures.
pub mod scope {
    pub use monotelemetry_core::scope::Binding;
    #[doc(no_inline)]
    pub use monotelemetry_core::scope::ScopeGuard;
    pub use monotelemetry_core::scope::Scoped;
}

pub mod propagation;
pub mod sink;

mod delivery;
pub use self::delivery::Sink;

mod pipeline;
pub use self::pipeline::Emitter;
pub use self::pipeline::prepare as __prepare;

mod diagnostic;
mod input;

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
