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
use std::sync::OnceLock;

use scopes::ScopeGuard;
use serde::Serialize;
use serde_json::Map;
use serde_json::Value as Json;

use crate::Body;
use crate::Context;
use crate::Event;
use crate::Fields;
use crate::Scope;
use crate::Sink;
use crate::Source;
use crate::Timestamp;
use crate::Value;
use crate::scope::EMITTER;
use crate::scope::Emitting;
use crate::scope::Origin;
use crate::sink::Drain;
use crate::sink::Route;
use crate::sink::warn;

pub(crate) static GLOBAL: OnceLock<Emitter> = OnceLock::new();

#[doc(hidden)]
pub static SPAN_CONTEXT: OnceLock<fn(Context) -> Context> = OnceLock::new();

#[doc(hidden)]
pub fn event_context(scope: &Scope) -> Context {
    let fields = scope.context();
    match SPAN_CONTEXT.get() {
        Some(enrich) => enrich(fields),
        None => fields,
    }
}

/// An emitter has already been installed for this process.
///
/// ```rust
/// # use monotelemetry_core::Emitter;
/// let app = Emitter::builder().build();
/// app.install().unwrap();
/// assert!(app.install().is_err());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetGlobalEmitterError;

impl fmt::Display for SetGlobalEmitterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a global MonoTelemetry emitter is already installed")
    }
}

impl std::error::Error for SetGlobalEmitterError {}

struct Inner {
    source: Arc<Map<String, Json>>,
    sinks: Vec<Box<dyn Sink>>,
}

/// Routes events to one or more sinks with a common source. Clones share the same sinks.
///
/// ```rust
/// # use monotelemetry_core::{Emitter, Sink};
/// fn for_uploads(output: impl Sink) -> Emitter {
///     Emitter::builder()
///         .source("service", "uploads")
///         .sink(output)
///         .build()
/// }
/// ```
#[derive(Clone)]
pub struct Emitter(Arc<Inner>);

impl Default for Emitter {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl Emitter {
    /// Starts with no source fields and no sinks. Building an emitter does not install it.
    ///
    /// ```rust
    /// # use monotelemetry_core::Emitter;
    /// let builder = Emitter::builder().source("service", "uploads");
    /// assert_eq!(builder.source_fields()["service"], "uploads");
    /// ```
    pub fn builder() -> EmitterBuilder {
        EmitterBuilder::default()
    }

    /// Binds only the emitter until the guard drops. Context changes remain visible, including the
    /// end of an outer binding. Drop the guard before `.await`.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Emitter, Scope};
    /// let indexer = Emitter::builder().build();
    /// let file = Scope::current().with("file_id", "F42").enter();
    /// let _output = indexer.bind();
    /// assert_eq!(Scope::current().get("file_id"), Some("F42"));
    /// drop(file);
    /// assert_eq!(Scope::current().get("file_id"), None);
    /// ```
    pub fn bind(&self) -> ScopeGuard {
        EMITTER.bind(self.clone())
    }

    /// Captures the current bindings with this emitter selected. The snapshot keeps its IDs even
    /// after their original guards drop.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Emitter, Scope};
    /// let indexer = Emitter::builder().build();
    /// let saved = {
    ///     let _file = Scope::current().with("file_id", "F42").enter();
    ///     indexer.scope()
    /// };
    /// assert_eq!(saved.get("file_id"), Some("F42"));
    /// ```
    pub fn scope(&self) -> Scope {
        Scope::current().with_emitter(self)
    }

    /// Installs this emitter as the process default. A second installation returns
    /// [`SetGlobalEmitterError`], even after shutdown.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Emitter, Sink, SetGlobalEmitterError};
    /// fn start(output: impl Sink) -> Result<Emitter, SetGlobalEmitterError> {
    ///     let app = Emitter::builder().sink(output).build();
    ///     app.install()?;
    ///     Ok(app)
    /// }
    /// ```
    pub fn install(&self) -> Result<(), SetGlobalEmitterError> {
        GLOBAL.set(self.clone()).map_err(|_| SetGlobalEmitterError)
    }

    /// Waits for pending writes while keeping buffered sinks open. Completion does not guarantee
    /// delivery.
    ///
    /// ```rust
    /// # use monotelemetry_core::Emitter;
    /// async fn checkpoint(app: &Emitter) {
    ///     app.flush().await;
    /// }
    /// ```
    pub async fn flush(&self) {
        self.finish(false).await
    }

    /// Waits for pending writes and closes participating sinks, including shared clones. Finish
    /// producers first. A separate flush is unnecessary. Completion does not guarantee delivery.
    ///
    /// ```rust
    /// # use monotelemetry_core::Emitter;
    /// async fn finish(app: &Emitter) {
    ///     app.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        self.finish(true).await
    }

    /// Waits for pending writes while keeping buffered sinks open. Use this from synchronous code
    /// with the `blocking` feature. Completion does not guarantee delivery.
    ///
    /// ```rust
    /// # use monotelemetry_core::Emitter;
    /// fn checkpoint(app: &Emitter) {
    ///     app.blocking_flush();
    /// }
    /// ```
    #[cfg(feature = "blocking")]
    pub fn blocking_flush(&self) {
        futures_executor::block_on(self.flush())
    }

    /// Waits for pending writes and closes participating sinks, including shared clones. Finish
    /// producers first. A separate flush is unnecessary. Use this from synchronous code with the
    /// `blocking` feature. Completion does not guarantee delivery.
    ///
    /// ```rust
    /// # use monotelemetry_core::Emitter;
    /// fn finish(app: &Emitter) {
    ///     app.blocking_shutdown();
    /// }
    /// ```
    #[cfg(feature = "blocking")]
    pub fn blocking_shutdown(&self) {
        futures_executor::block_on(self.shutdown())
    }

    async fn finish(&self, shutdown: bool) {
        let mut drain = Drain::new(shutdown);
        for sink in &self.0.sinks {
            Scope::suppress(|| sink.drain(&mut drain));
        }
        drain.run().await
    }

    pub(crate) fn enabled(&self) -> bool {
        !self.0.sinks.is_empty()
    }

    #[doc(hidden)]
    pub fn prepare<'a>(
        &'a self,
        scope: &'a Scope,
        name: impl Into<Cow<'static, str>>,
    ) -> Option<PendingEvent<'a>> {
        let _guard = Emitting::enter(Origin::Event)?;
        let name = name.into();
        let mut route = Route::default();
        if !route.select(&self.0.sinks, &name) {
            return None;
        }
        Some(PendingEvent {
            name,
            source: &self.0.source,
            scope,
            route,
            sinks: &self.0.sinks,
        })
    }
}

#[doc(hidden)]
pub struct PendingEvent<'a> {
    name: Cow<'static, str>,
    source: &'a Arc<Map<String, Json>>,
    scope: &'a Scope,
    route: Route,
    sinks: &'a [Box<dyn Sink>],
}

#[doc(hidden)]
impl PendingEvent<'_> {
    pub fn emit(self, body: Fields<'_>) {
        self.dispatch(
            None,
            None,
            || body.into(),
            Timestamp::now(),
            Origin::Event,
            None,
        );
    }

    fn dispatch(
        mut self,
        component: Option<Cow<'static, str>>,
        location: Option<Cow<'static, str>>,
        body: impl FnOnce() -> Body,
        time: Timestamp,
        origin: Origin,
        context: Option<Context>,
    ) {
        let Some(_guard) = Emitting::enter(origin) else {
            return;
        };
        let _scope = self.scope.enter();
        let event = Event {
            time,
            name: self.name,
            source: Source::at(self.source, component, location),
            context: context.unwrap_or_else(|| event_context(self.scope)),
            body: body(),
        };
        self.route.deliver(self.sinks, event);
    }
}

#[inline]
#[doc(hidden)]
pub fn emit_static(
    pending: PendingEvent<'_>,
    values: &'static [&'static str; 2],
    body: &[(&'static str, Value<'_>)],
) {
    pending.dispatch(
        Some(values[0].into()),
        Some(values[1].into()),
        || Body::from_static(body),
        Timestamp::now(),
        Origin::Event,
        None,
    );
}

#[doc(hidden)]
pub fn emit_at(
    pending: PendingEvent<'_>,
    context: Context,
    time: Timestamp,
    component: &str,
    location: Option<String>,
    body: Map<String, Json>,
) {
    pending.dispatch(
        Some(component.to_owned().into()),
        location.map(Cow::Owned),
        || body.into(),
        time,
        Origin::Event,
        Some(context),
    );
}

#[doc(hidden)]
pub fn emit_record(
    pending: PendingEvent<'_>,
    origin: Origin,
    target: &str,
    module: Option<&str>,
    file: Option<&str>,
    line: Option<u32>,
    body: Fields<'_>,
) {
    let component = if target.is_empty() {
        module.unwrap_or_default()
    } else {
        target
    };
    let file = file.unwrap_or_default();
    let location = match line {
        Some(line) => Some(Cow::Owned(format!("{file}:{line}"))),
        None if !file.is_empty() => Some(Cow::Owned(file.to_owned())),
        None => None,
    };
    pending.dispatch(
        (!component.is_empty()).then(|| component.to_owned().into()),
        location,
        || body.into(),
        Timestamp::now(),
        origin,
        None,
    );
}

/// Collects source fields and output sinks for a new [`Emitter`].
///
/// ```rust
/// # use monotelemetry_core::Emitter;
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
    /// # use monotelemetry_core::Emitter;
    /// let builder = Emitter::builder().source("service", "uploads");
    /// assert_eq!(builder.source_fields()["service"], "uploads");
    /// ```
    pub fn source_fields(&self) -> &Map<String, Json> {
        &self.source
    }

    /// Adds a JSON source field. The first value for a key wins. Serialization errors produce a
    /// diagnostic and a null value.
    ///
    /// ```rust
    /// # use monotelemetry_core::Emitter;
    /// let builder = Emitter::builder()
    ///     .source("region", "eu")
    ///     .source("region", "us");
    /// assert_eq!(builder.source_fields()["region"], "eu");
    /// ```
    pub fn source(mut self, key: impl Into<String>, value: impl Serialize) -> Self {
        self.source.entry(key).or_insert_with(|| {
            serde_json::to_value(value).unwrap_or_else(|_| {
                warn("source", "could not serialize a field, using null");
                Json::Null
            })
        });
        self
    }

    /// Appends an output. Each accepting sink receives its own event.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Emitter, Sink};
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
    /// # use monotelemetry_core::{Emitter, Sink};
    /// fn local(output: impl Sink) -> Emitter {
    ///     Emitter::builder().sink(output).build()
    /// }
    /// ```
    pub fn build(self) -> Emitter {
        Emitter(Arc::new(Inner {
            source: Arc::new(self.source),
            sinks: self.sinks,
        }))
    }
}
