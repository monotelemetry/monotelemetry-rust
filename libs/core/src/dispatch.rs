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
//! Emitter implementations use [`Dispatch`], [`install`], [`bind`] and [`scope`] to supply that
//! destination. Instrumented libraries can take a [`Scope`] and call [`emit`].

use std::cell::Cell;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::SystemTime;

use scopes::Key;
use scopes::ScopeGuard;

use crate::Context;
use crate::Event;
use crate::Scope;
use crate::event::Body;
use crate::event::Source;
use crate::event::Value;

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

/// Delivery contract for emitter implementations. Applications can pass `emitter.scope()` to
/// libraries that accept a [`Scope`].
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
    ///     if d.enabled(&event.name) {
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
pub fn install(emitter: Arc<dyn Dispatch>) -> bool {
    GLOBAL.set(emitter).is_ok()
}

/// Selects an emitter until the guard drops, leaving other bindings independent.
///
/// ```rust
/// # use std::sync::Arc;
/// # use monotelemetry_core::dispatch::{self, Dispatch};
/// fn with_emitter(app: Arc<dyn Dispatch>, work: impl FnOnce()) {
///     let _guard = dispatch::bind(app);
///     work();
/// }
/// ```
pub fn bind(emitter: Arc<dyn Dispatch>) -> ScopeGuard {
    LOCAL.bind(emitter)
}

/// Saves the current bindings with the given emitter selected.
///
/// ```rust
/// # use std::sync::Arc;
/// # use monotelemetry_core::{Context, Scope, dispatch::{self, Dispatch}};
/// fn request(app: Arc<dyn Dispatch>) -> Scope {
///     Context::current()
///         .with("file_id", "F42")
///         .attach(&dispatch::scope(app))
/// }
/// ```
pub fn scope(emitter: Arc<dyn Dispatch>) -> Scope {
    Scope::current().with(&LOCAL, emitter)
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

/// Emits using the saved bindings, falling back to the process default when there is no
/// local emitter. This call supplies no automatic component or code location.
///
/// ```rust
/// # use monotelemetry_core::{Scope, dispatch, event::Body};
/// fn uploaded(file: &Scope, size: u64) {
///     dispatch::emit(file, "file.uploaded", || {
///         Body::from([("size_bytes", size.into())])
///     });
/// }
/// ```
pub fn emit(scope: &Scope, name: &'static str, body: impl FnOnce() -> Body) {
    if let Some(pending) = prepare(scope, name) {
        pending.emit(None, None, |_| body());
    }
}

/// Selects the local or default emitter before a capture adapter formats a record.
/// Returns `None` when the record would be ignored.
///
/// ```rust
/// # use monotelemetry_core::{event::Body, Scope, dispatch};
/// let scope = Scope::current();
/// if let Some(log) = dispatch::prepare(&scope, "log") {
///     log.emit(Some("worker"), None, |_| {
///         Body::from([("message", "done".into())])
///     });
/// }
/// ```
pub fn prepare<'a>(scope: &'a Scope, name: &'static str) -> Option<PendingEvent<'a>> {
    let dispatch = scope.get(&LOCAL).or_else(|| GLOBAL.get())?;
    PendingEvent::new(scope, name, dispatch.as_ref())
}

/// A single accepted event bound to its original emitter and scope.
///
/// ```rust
/// use monotelemetry_core::Scope;
/// use monotelemetry_core::dispatch;
/// use monotelemetry_core::event::Body;
///
/// if let Some(event) = dispatch::prepare(&Scope::current(), "file.uploaded") {
///     event.emit(Some("uploads"), None, |_| Body::default());
/// }
/// ```
pub struct PendingEvent<'a> {
    name: &'static str,
    dispatch: &'a dyn Dispatch,
    scope: &'a Scope,
}

impl<'a> PendingEvent<'a> {
    /// Checks a specific destination without changing the scope's bindings.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Scope, dispatch::{Dispatch, PendingEvent}};
    /// fn enabled(output: &dyn Dispatch) -> bool {
    ///     PendingEvent::new(&Scope::current(), "file.uploaded", output).is_some()
    /// }
    /// ```
    pub fn new(scope: &'a Scope, name: &'static str, dispatch: &'a dyn Dispatch) -> Option<Self> {
        let _guard = Emitting::enter()?;
        if !dispatch.enabled(name) {
            return None;
        }
        Some(Self {
            name,
            dispatch,
            scope,
        })
    }

    #[doc(hidden)]
    #[inline]
    pub fn emit_static<const N: usize>(
        self,
        component: &'static str,
        location: &'static str,
        fields: impl FnOnce() -> [(&'static str, Value); N],
    ) {
        self.deliver(
            Some(Value::from_static(component)),
            Some(Value::from_static(location)),
            |_| Body::from_unique(fields()),
        );
    }

    /// Supplies call site defaults and builds the body. Changes to the context
    /// apply only to this event.
    ///
    /// ```rust
    /// # use monotelemetry_core::{event::Body, dispatch::PendingEvent};
    /// fn capture(event: PendingEvent<'_>, message: &str) {
    ///     event.emit(None, None, |_| Body::from([("message", message.into())]));
    /// }
    /// ```
    pub fn emit(
        self,
        component: Option<&str>,
        location: Option<String>,
        body: impl FnOnce(&mut Context) -> Body,
    ) {
        self.deliver(component.map(Value::from), location.map(Value::from), body);
    }

    fn deliver(
        self,
        component: Option<Value>,
        location: Option<Value>,
        body: impl FnOnce(&mut Context) -> Body,
    ) {
        let Some(_guard) = Emitting::enter() else {
            return;
        };
        let _scope = self.scope.enter();
        let mut source = self.dispatch.source().clone();
        source.set_defaults(component, location);
        let mut context = Context::from(self.scope);
        let event = Event {
            time: match SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
                Ok(elapsed) => i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX),
                Err(before) => {
                    i64::try_from(-(before.duration().as_nanos() as i128)).unwrap_or(i64::MIN)
                }
            },
            name: self.name.into(),
            body: body(&mut context),
            context,
            source,
        };
        self.dispatch.emit(event);
    }
}
