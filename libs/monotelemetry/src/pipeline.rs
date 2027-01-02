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

use std::fmt;
use std::sync::Arc;

use monotelemetry_core::dispatch;
use monotelemetry_core::dispatch::Dispatch;
use monotelemetry_core::dispatch::PendingEvent;
use monotelemetry_core::event::Source;
use monotelemetry_core::scope::Binding;
use serde::Serialize;

use crate::Event;
use crate::Sink;
use crate::input::capture;

/// An emitter has already been installed for this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetGlobalEmitterError;

impl fmt::Display for SetGlobalEmitterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a global MonoTelemetry emitter is already installed")
    }
}

impl std::error::Error for SetGlobalEmitterError {}

#[derive(Default)]
struct Outputs {
    source: Source,
    sinks: Vec<Box<dyn Sink>>,
}

impl Dispatch for Outputs {
    fn source(&self) -> &Source {
        &self.source
    }

    fn enabled(&self, name: &str) -> bool {
        self.sinks.enabled(name)
    }

    fn emit(&self, event: Event) {
        self.sinks.emit(event);
    }
}

/// Routes events to one or more sinks with a common source. Clones share the same sinks.
/// `Emitter::default()` creates an independent emitter with no source fields or sinks.
/// It neither reads nor installs the process default.
///
/// Use `Scope::bind(emitter)` for a synchronous block, `work.bind(emitter)` for a task or
/// `base.with(emitter)` for a snapshot. Pass `emitter.clone()` to reuse the same output later.
///
/// ```rust
/// use monotelemetry::Emitter;
/// use monotelemetry::Scope;
/// use monotelemetry::sink::TerminalSink;
///
/// let uploads = Emitter::builder()
///     .source("service", "uploads")
///     .sink(TerminalSink::new().show_source(true))
///     .build();
///
/// {
///     let _guard = Scope::bind(uploads);
///     monotelemetry::event!("file.uploaded", size_bytes = 4096);
/// }
/// ```
#[derive(Clone, Default)]
pub struct Emitter {
    outputs: Arc<Outputs>,
}

#[doc(hidden)]
#[inline]
pub fn prepare(name: &'static str, emitter: Option<Emitter>) -> Option<PendingEvent> {
    match emitter {
        Some(app) => PendingEvent::new(name, app.outputs),
        None => dispatch::prepare(name),
    }
}

impl From<Emitter> for Binding {
    fn from(emitter: Emitter) -> Self {
        dispatch::binding(emitter.outputs)
    }
}

impl Emitter {
    /// Starts with no source fields and no sinks. Building an emitter does not install it.
    ///
    /// ```rust
    /// # use monotelemetry::Emitter;
    /// let builder = Emitter::builder().source("service", "uploads");
    /// assert_eq!(builder.as_ref().len(), 1);
    /// ```
    pub fn builder() -> EmitterBuilder {
        EmitterBuilder::default()
    }

    /// Installs this emitter as the process default. A second installation returns
    /// [`SetGlobalEmitterError`].
    ///
    /// ```rust
    /// # use monotelemetry::{Emitter, Sink, emitter::SetGlobalEmitterError};
    /// fn start(output: impl Sink) -> Result<Emitter, SetGlobalEmitterError> {
    ///     let app = Emitter::builder().sink(output).build();
    ///     app.install()?;
    ///     Ok(app)
    /// }
    /// ```
    pub fn install(&self) -> Result<(), SetGlobalEmitterError> {
        if dispatch::install(self.outputs.clone()) {
            Ok(())
        } else {
            Err(SetGlobalEmitterError)
        }
    }
}

/// Collects source fields and output sinks for a new [`Emitter`].
///
/// ```rust
/// # use monotelemetry::Emitter;
/// let builder = Emitter::builder()
///     .source("service", "uploads")
///     .source("region", "eu");
/// assert_eq!(builder.as_ref().len(), 2);
/// ```
#[derive(Default)]
pub struct EmitterBuilder {
    outputs: Outputs,
}

impl AsRef<Source> for EmitterBuilder {
    fn as_ref(&self) -> &Source {
        &self.outputs.source
    }
}

impl EmitterBuilder {
    /// Adds a JSON source field. Reusing a key replaces its value. Serialization errors produce a
    /// diagnostic and a null value.
    ///
    /// ```rust
    /// # use monotelemetry::Emitter;
    /// let builder = Emitter::builder()
    ///     .source("region", "eu")
    ///     .source("region", "us");
    /// assert_eq!(builder.as_ref().get("region").unwrap().as_str(), Some("us"));
    /// ```
    pub fn source(mut self, key: impl Into<String>, value: impl Serialize) -> Self {
        self.outputs.source.insert(key.into(), capture(&value));
        self
    }

    /// Appends an output. Each accepting sink receives its own event.
    ///
    /// ```rust
    /// # use monotelemetry::{Emitter, Sink};
    /// fn fan_out(first: impl Sink, second: impl Sink) -> Emitter {
    ///     Emitter::builder().sink(first).sink(second).build()
    /// }
    /// ```
    pub fn sink(mut self, sink: impl Sink) -> Self {
        self.outputs.sinks.push(Box::new(sink));
        self
    }

    /// Creates a local emitter. Without any sinks the emitter discards events.
    ///
    /// ```rust
    /// # use monotelemetry::{Emitter, Sink};
    /// fn local(output: impl Sink) -> Emitter {
    ///     Emitter::builder().sink(output).build()
    /// }
    /// ```
    pub fn build(self) -> Emitter {
        if self.outputs.sinks.is_empty() {
            return Emitter::default();
        }
        Emitter {
            outputs: Arc::new(self.outputs),
        }
    }
}
