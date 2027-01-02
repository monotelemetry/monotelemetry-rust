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

//! Capture adapters use [`prepare`] to check the destination before building a record.
//! Emitter implementations use [`Dispatch`], [`install`] and [`binding`] to supply that
//! destination.

use std::cell::Cell;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::SystemTime;

use scopes::Binding;
use scopes::Key;

use crate::Context;
use crate::Event;
use crate::Scope;
use crate::event::Body;
use crate::event::Source;

static GLOBAL: OnceLock<Arc<dyn Dispatch>> = OnceLock::new();
static LOCAL: Key<Arc<dyn Dispatch>> = Key::new();

thread_local! {
    static EMITTING: Cell<bool> = const { Cell::new(false) };
}

struct Emitting;

impl Emitting {
    fn enter() -> Option<Self> {
        if EMITTING.try_with(|flag| flag.replace(true)).ok()? {
            return None;
        }
        Some(Self)
    }
}

impl Drop for Emitting {
    fn drop(&mut self) {
        EMITTING.set(false);
    }
}

/// Delivery contract for emitter implementations.
///
/// ```rust
/// use monotelemetry_core::Event;
/// use monotelemetry_core::dispatch::Dispatch;
/// use monotelemetry_core::event::Source;
///
/// struct Output(Source);
/// impl Dispatch for Output {
///     fn source(&self) -> &Source {
///         &self.0
///     }
///     fn enabled(&self, name: &str) -> bool {
///         name.starts_with("file.")
///     }
///     fn emit(&self, event: Event) {
///         println!("{}", event.name);
///     }
/// }
/// ```
pub trait Dispatch: Send + Sync + 'static {
    /// Returns the source shared by events from this emitter.
    ///
    /// ```rust
    /// # use monotelemetry_core::dispatch::Dispatch;
    /// fn service(d: &dyn Dispatch) -> Option<&str> {
    ///     d.source().get("service")?.as_str()
    /// }
    /// ```
    fn source(&self) -> &Source;

    /// Checks the event name before evaluating fields. Keep this check free of side effects.
    ///
    /// ```rust
    /// # use monotelemetry_core::dispatch::Dispatch;
    /// fn recording(d: &dyn Dispatch) -> bool {
    ///     d.enabled("file.uploaded")
    /// }
    /// ```
    fn enabled(&self, name: &str) -> bool;

    /// Receives an accepted event with its source and context.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Event, dispatch::Dispatch};
    /// fn forward(d: &dyn Dispatch, event: Event) {
    ///     if d.enabled(event.name) {
    ///         d.emit(event);
    ///     }
    /// }
    /// ```
    fn emit(&self, event: Event);
}

/// Installs the process default. Returns false if another emitter was installed first.
///
/// ```rust
/// # use std::sync::Arc;
/// # use monotelemetry_core::dispatch::{self, Dispatch};
/// fn start(app: Arc<dyn Dispatch>) {
///     assert!(dispatch::install(app));
/// }
/// ```
#[must_use]
pub fn install(emitter: Arc<dyn Dispatch>) -> bool {
    GLOBAL.set(emitter).is_ok()
}

/// Pairs an emitter with the local dispatch key without activating it.
///
/// ```rust
/// # use std::sync::Arc;
/// # use monotelemetry_core::{Scope, dispatch::{self, Dispatch}};
/// fn request(base: &Scope, app: Arc<dyn Dispatch>) -> Scope {
///     base.with(dispatch::binding(app))
/// }
/// ```
pub fn binding(emitter: Arc<dyn Dispatch>) -> Binding {
    LOCAL.value(emitter)
}

/// Suppresses recursive events while a synchronous callback runs.
///
/// ```rust
/// # use monotelemetry_core::dispatch::suppress;
/// let text = suppress(|| format!("size={}", 42));
/// ```
pub fn suppress<R>(f: impl FnOnce() -> R) -> R {
    let _guard = Emitting::enter();
    f()
}

/// Checks the current emitter before evaluating fields. An accepted event keeps the
/// current scope and destination until delivery.
///
/// ```rust
/// # use monotelemetry_core::{dispatch, event::Body};
/// if let Some(log) = dispatch::prepare("log") {
///     log.emit(|_, _| Body::from_iter([("message", "done".into())]));
/// }
/// ```
#[inline]
pub fn prepare(name: &'static str) -> Option<PendingEvent> {
    PendingEvent::prepare(name, None)
}

/// A single accepted event bound to its original emitter and scope.
///
/// ```rust
/// use monotelemetry_core::dispatch;
/// use monotelemetry_core::event::Body;
/// if let Some(event) = dispatch::prepare("file.uploaded") {
///     event.emit(|_, context| {
///         context.insert("file_id", "F42");
///         Body::default()
///     });
/// }
/// ```
pub struct PendingEvent {
    name: &'static str,
    explicit: Option<Arc<dyn Dispatch>>,
    scope: Scope,
}

impl PendingEvent {
    /// Checks a specific destination without changing the scope's bindings.
    ///
    /// ```rust
    /// # use std::sync::Arc;
    /// # use monotelemetry_core::dispatch::{Dispatch, PendingEvent};
    /// fn enabled(output: Arc<dyn Dispatch>) -> bool {
    ///     PendingEvent::new("file.uploaded", output).is_some()
    /// }
    /// ```
    pub fn new(name: &'static str, dispatch: Arc<dyn Dispatch>) -> Option<Self> {
        Self::prepare(name, Some(dispatch))
    }

    #[inline]
    fn prepare(name: &'static str, explicit: Option<Arc<dyn Dispatch>>) -> Option<Self> {
        let _guard = Emitting::enter()?;
        let event = Self {
            name,
            explicit,
            scope: Scope::current(),
        };
        event.dispatch()?.enabled(name).then_some(event)
    }

    #[inline]
    fn dispatch(&self) -> Option<&dyn Dispatch> {
        self.explicit
            .as_ref()
            .or_else(|| self.scope.get(&LOCAL))
            .or_else(|| GLOBAL.get())
            .map(AsRef::as_ref)
    }

    /// Builds the body and delivers this event. Changes to source and context apply only to this
    /// event.
    ///
    /// ```rust
    /// # use monotelemetry_core::{event::Body, dispatch::PendingEvent};
    /// fn capture(event: PendingEvent, message: &str) {
    ///     event.emit(|_, _| Body::from_iter([("message", message.into())]));
    /// }
    /// ```
    #[inline]
    pub fn emit(self, body: impl FnOnce(&mut Source, &mut Context) -> Body) {
        let Some(_guard) = Emitting::enter() else {
            return;
        };
        let _scope = self.scope.enter();
        let Some(dispatch) = self.dispatch() else {
            return;
        };
        let mut source = dispatch.source().clone();
        let mut context = Context::from_scope(&self.scope);
        let event = Event {
            time: match SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
                Ok(elapsed) => i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX),
                Err(before) => {
                    i64::try_from(-(before.duration().as_nanos() as i128)).unwrap_or(i64::MIN)
                }
            },
            name: self.name,
            body: body(&mut source, &mut context),
            context,
            source,
        };
        dispatch.emit(event);
    }
}
