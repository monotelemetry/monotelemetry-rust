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

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use monotelemetry_core::__private::Dispatch;
use monotelemetry_core::__private::EmitterHandle;
use monotelemetry_core::__private::PendingEvent;
use monotelemetry_core::ScopeGuard;
use serde::Serialize;
use serde_json::Map;
use serde_json::Value as Json;

use crate::Event;
use crate::Scope;
use crate::Sink;
use crate::delivery::Registration;
use crate::event::ValueRef;
use crate::input::to_json;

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
    closed: AtomicBool,
    writers: Vec<Registration>,
    sinks: Vec<Box<dyn Sink>>,
}

impl Dispatch for Outputs {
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
    handle: EmitterHandle,
    outputs: Arc<Outputs>,
}

impl Emitter {
    /// Starts with no source fields and no sinks. Building an emitter does not install it.
    ///
    /// ```rust
    /// # use monotelemetry::Emitter;
    /// let builder = Emitter::builder().source("service", "uploads");
    /// assert_eq!(builder.source_fields().len(), 1);
    /// ```
    pub fn builder() -> EmitterBuilder {
        EmitterBuilder::default()
    }

    /// Binds only the emitter until the guard drops. Context changes remain visible, including the
    /// end of an outer binding. Drop the guard before `.await`.
    ///
    /// ```rust
    /// # use monotelemetry::{Emitter, Scope};
    /// let indexer = Emitter::builder().build();
    /// let file = Scope::current().with("file_id", "F42").enter();
    /// let _output = indexer.bind();
    /// assert_eq!(Scope::current().get("file_id"), Some("F42"));
    /// drop(file);
    /// assert_eq!(Scope::current().get("file_id"), None);
    /// ```
    pub fn bind(&self) -> ScopeGuard {
        self.handle.bind()
    }

    /// Captures the current bindings with this emitter selected. The snapshot keeps its IDs even
    /// after their original guards drop.
    ///
    /// ```rust
    /// # use monotelemetry::{Emitter, Scope};
    /// let indexer = Emitter::builder().build();
    /// let saved = {
    ///     let _file = Scope::current().with("file_id", "F42").enter();
    ///     indexer.scope()
    /// };
    /// assert_eq!(saved.get("file_id"), Some("F42"));
    /// ```
    pub fn scope(&self) -> Scope {
        self.handle.scope()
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
        if self.handle.try_install() {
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

    /// Waits for pending writes while keeping buffered sinks open. Use this from synchronous code
    /// with the `blocking` feature. Completion does not guarantee delivery.
    ///
    /// ```rust
    /// # use monotelemetry::Emitter;
    /// fn checkpoint(app: &Emitter) {
    ///     app.blocking_flush();
    /// }
    /// ```
    #[cfg(feature = "blocking")]
    pub fn blocking_flush(&self) {
        futures_executor::block_on(self.flush())
    }

    /// Runs [`Self::shutdown`] synchronously with the `blocking` feature. A shared database
    /// writer stays open until its last emitter shuts down.
    ///
    /// ```rust
    /// # use monotelemetry::Emitter;
    /// fn finish(app: &Emitter) {
    ///     app.blocking_shutdown();
    /// }
    /// ```
    #[cfg(feature = "blocking")]
    pub fn blocking_shutdown(&self) {
        futures_executor::block_on(self.shutdown())
    }

    #[doc(hidden)]
    pub fn prepare<'a>(
        &'a self,
        scope: &'a Scope,
        name: impl Into<Cow<'static, str>>,
    ) -> Option<PendingEvent<'a>> {
        self.handle.prepare(scope, name)
    }
}

/// Collects source fields and output sinks for a new [`Emitter`].
///
/// ```rust
/// # use monotelemetry::Emitter;
/// let builder = Emitter::builder()
///     .source("service", "uploads")
///     .source("region", "eu");
/// assert_eq!(builder.source_fields().len(), 2);
/// ```
#[derive(Default)]
pub struct EmitterBuilder {
    source: Map<String, Json>,
    sinks: Vec<Box<dyn Sink>>,
}

impl EmitterBuilder {
    /// Borrows the configured fields before building the emitter. These can also populate an
    /// exporter resource.
    ///
    /// ```rust
    /// # use monotelemetry::Emitter;
    /// let builder = Emitter::builder().source("service", "uploads");
    /// assert_eq!(
    ///     builder.source_fields().next().unwrap().1.as_str(),
    ///     Some("uploads")
    /// );
    /// ```
    pub fn source_fields(&self) -> impl ExactSizeIterator<Item = (&str, ValueRef<'_>)> {
        self.source
            .iter()
            .map(|(key, value)| (key.as_str(), ValueRef::from(value)))
    }

    /// Adds a JSON source field. Reusing a key replaces its value. Serialization errors produce a
    /// diagnostic and a null value.
    ///
    /// ```rust
    /// # use monotelemetry::Emitter;
    /// let builder = Emitter::builder()
    ///     .source("region", "eu")
    ///     .source("region", "us");
    /// assert_eq!(
    ///     builder.source_fields().next().unwrap().1.as_str(),
    ///     Some("us")
    /// );
    /// ```
    pub fn source(mut self, key: impl Into<String>, value: impl Serialize) -> Self {
        self.source.insert(key.into(), to_json(&value));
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
            closed: AtomicBool::new(false),
            writers: Registration::collect(&self.sinks),
            sinks: self.sinks,
        });
        Emitter {
            handle: EmitterHandle::new(self.source, outputs.clone()),
            outputs,
        }
    }
}
