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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use monotelemetry_core::dispatch;
use monotelemetry_core::dispatch::Dispatch;
use monotelemetry_core::dispatch::PendingEvent;
use monotelemetry_core::event::Source;
use monotelemetry_core::scope::ScopeGuard;
use serde::Serialize;

use crate::Event;
use crate::Scope;
use crate::Sink;
use crate::delivery::Registration;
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
    closed: AtomicBool,
    writers: Vec<Registration>,
    sinks: Vec<Box<dyn Sink>>,
}

impl Dispatch for Outputs {
    fn source(&self) -> &Source {
        &self.source
    }

    fn enabled(&self, name: &str) -> bool {
        !self.closed.load(Ordering::Acquire) && self.sinks.enabled(name)
    }

    fn emit(&self, event: Event) {
        self.sinks.emit(event);
    }
}

/// Routes events to one or more sinks with a common source. Clones share the same sinks.
///
/// ```rust
/// # use monotelemetry::{Emitter, Sink};
/// fn for_uploads(output: impl Sink) -> Emitter {
///     Emitter::builder()
///         .source("service", "uploads")
///         .sink(output)
///         .build()
/// }
/// ```
#[derive(Clone, Default)]
pub struct Emitter {
    outputs: Arc<Outputs>,
}

#[doc(hidden)]
pub fn prepare<'a>(
    scope: &'a Scope,
    name: &'static str,
    emitter: Option<&'a Emitter>,
) -> Option<PendingEvent<'a>> {
    match emitter {
        Some(app) => PendingEvent::new(scope, name, app.outputs.as_ref()),
        None => dispatch::prepare(scope, name),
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

    /// Binds only the emitter until the guard drops. Context changes remain visible, including the
    /// end of an outer binding. Drop the guard before `.await`.
    ///
    /// ```rust
    /// # use monotelemetry::{Context, Emitter};
    /// let indexer = Emitter::builder().build();
    /// let file = Context::current().with("file_id", "F42").bind();
    /// let _output = indexer.bind();
    /// assert_eq!(Context::current().get("file_id"), Some("F42"));
    /// drop(file);
    /// assert_eq!(Context::current().get("file_id"), None);
    /// ```
    pub fn bind(&self) -> ScopeGuard {
        dispatch::bind(self.outputs.clone())
    }

    /// Captures the current bindings with this emitter selected. The snapshot keeps its IDs even
    /// after their original guards drop.
    ///
    /// ```rust
    /// # use monotelemetry::{Context, Emitter};
    /// let indexer = Emitter::builder().build();
    /// let saved = {
    ///     let _file = Context::current().with("file_id", "F42").bind();
    ///     indexer.scope()
    /// };
    /// assert_eq!(Context::from(&saved).get("file_id"), Some("F42"));
    /// ```
    pub fn scope(&self) -> Scope {
        dispatch::scope(self.outputs.clone())
    }

    /// Installs this emitter as the process default. A second installation returns
    /// [`SetGlobalEmitterError`], even after shutdown.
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

    /// Waits for pending writes while keeping buffered sinks open. Completion does not guarantee
    /// delivery.
    ///
    /// ```rust
    /// # use monotelemetry::Emitter;
    /// async fn checkpoint(app: &Emitter) {
    ///     app.flush().await;
    /// }
    /// ```
    pub async fn flush(&self) {
        let closed = self.outputs.closed.load(Ordering::Acquire);
        for writer in &self.outputs.writers {
            writer.run(closed).await;
        }
    }

    /// Stops this emitter and its clones and waits for pending writes. A shared database writer
    /// stays open until its last emitter shuts down. Finish producers first.
    /// If waiting is cancelled, call `shutdown` again on any clone to resume it.
    ///
    /// ```rust
    /// # use monotelemetry::Emitter;
    /// async fn finish(app: &Emitter) {
    ///     app.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        self.outputs.closed.store(true, Ordering::Release);
        for writer in &self.outputs.writers {
            writer.run(true).await;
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
    source: Source,
    sinks: Vec<Box<dyn Sink>>,
}

impl AsRef<Source> for EmitterBuilder {
    fn as_ref(&self) -> &Source {
        &self.source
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
        self.source.insert(key.into(), capture(&value));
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
        self.sinks.push(Box::new(sink));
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
        if self.sinks.is_empty() {
            return Emitter::default();
        }
        let outputs = Arc::new(Outputs {
            source: self.source,
            closed: AtomicBool::new(false),
            writers: Registration::collect(&self.sinks),
            sinks: self.sinks,
        });
        Emitter { outputs }
    }
}
