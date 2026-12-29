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
use std::cell::RefCell;
use std::fmt;
use std::sync::Arc;
use std::sync::OnceLock;

use scopes::Key;
use scopes::ScopeGuard;
use serde_json::Value as Json;

use crate::Body;
use crate::Context;
use crate::Emitter;
use crate::Timestamp;
use crate::TraceContext;
use crate::emitter::GLOBAL;
use crate::emitter::PendingEvent;

pub static CONTEXT: Key<Context> = Key::new();
pub static EMITTER: Key<Emitter> = Key::new();
static REMOTE: Key<TraceContext> = Key::new();

thread_local! {
    static EMITTING: RefCell<Option<Origin>> = const { RefCell::new(None) };
}

#[derive(Clone, Copy)]
#[doc(hidden)]
pub struct SpanIds {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub flags: u8,
}

#[doc(hidden)]
impl SpanIds {
    pub fn capture() -> Option<Self> {
        CAPTURE_SPAN.get().and_then(|capture| capture())
    }
}

#[doc(hidden)]
pub static CAPTURE_SPAN: OnceLock<fn() -> Option<SpanIds>> = OnceLock::new();

#[derive(Clone)]
#[doc(hidden)]
pub enum Origin {
    Event,
    Span(Option<SpanIds>),
    Log {
        level: &'static str,
        explicit_level: bool,
        formatted_message: Option<Arc<str>>,
        error_key: Option<Cow<'static, str>>,
    },
}

#[doc(hidden)]
impl Origin {
    pub fn log(
        body: &mut Body,
        level: &'static str,
        message: Option<Json>,
        error_key: Option<Cow<'static, str>>,
    ) -> Self {
        let explicit_level = body.contains_key("level");
        if !explicit_level {
            body.insert("level".into(), level.to_ascii_lowercase().into());
        }
        let formatted_message = match message {
            Some(value) if body.contains_key("message") => value.as_str().map(Into::into),
            Some(value) => {
                body.insert("message".into(), value);
                None
            }
            None => None,
        };
        Self::Log {
            level,
            explicit_level,
            formatted_message,
            error_key,
        }
    }
}

#[doc(hidden)]
pub fn origin() -> Origin {
    EMITTING.with_borrow(|current| current.clone().unwrap_or(Origin::Event))
}

pub(crate) struct Emitting;

impl Emitting {
    pub fn enter(origin: Origin) -> Option<Self> {
        EMITTING
            .try_with(|slot| {
                let mut active = slot.borrow_mut();
                if active.is_some() {
                    return None;
                }
                *active = Some(origin);
                Some(Self)
            })
            .ok()?
    }
}

impl Drop for Emitting {
    fn drop(&mut self) {
        EMITTING.set(None);
    }
}

/// A snapshot of the bindings used to emit events, including context, a local emitter and incoming
/// trace headers.
///
/// Derive a scope for related work. Use [`enter`](Self::enter) for synchronous code or
/// [`ScopedExt`](crate::ScopedExt) for a future or stream. A new task needs an explicit binding.
///
/// ```rust
/// use monotelemetry_core::Scope;
/// use monotelemetry_core::ScopedExt;
///
/// let file = Scope::current().with("file_id", "F42");
/// let work = async { assert_eq!(Scope::current().get("file_id"), Some("F42")) };
/// let task = work.in_scope(file);
/// ```
#[derive(Clone, Default)]
#[must_use = "Enter the returned scope or bind it to work."]
pub struct Scope(scopes::Scope);

impl From<Scope> for scopes::Scope {
    fn from(value: Scope) -> Self {
        value.0
    }
}

#[inline]
#[doc(hidden)]
pub fn current_or_parent(parent: impl FnOnce() -> Option<Scope>) -> Option<Scope> {
    if EMITTING.try_with(|slot| slot.borrow().is_some()).ok()? {
        return None;
    }
    let mut scope = Scope::current();
    if scope.0.get(&EMITTER).is_none()
        && scope.0.get(&CONTEXT).is_none()
        && scope.trace_context().is_none()
        && let Some(inherited) = parent()
    {
        scope = inherited;
    }
    if !scope.emitter()?.enabled() {
        return None;
    }
    Some(scope)
}

impl Scope {
    /// Captures the active bindings. If there is no local emitter, events fall back to the process
    /// default at emission time.
    ///
    /// ```rust
    /// # use monotelemetry_core::Scope;
    /// let before = Scope::current();
    /// let _guard = before.with("project_id", "P7").enter();
    /// assert_eq!(before.get("project_id"), None);
    /// assert_eq!(Scope::current().get("project_id"), Some("P7"));
    /// ```
    #[inline]
    pub fn current() -> Self {
        Self(scopes::Scope::current())
    }

    fn emitter(&self) -> Option<&Emitter> {
        self.0.get(&EMITTER).or_else(|| GLOBAL.get())
    }

    /// Skips events emitted during a synchronous callback. Use this around delivery code that could
    /// itself emit events.
    ///
    /// ```rust
    /// # use monotelemetry_core::Scope;
    /// fn deliver(send: impl FnOnce() -> std::io::Result<()>) -> std::io::Result<()> {
    ///     Scope::suppress(send)
    /// }
    /// ```
    pub fn suppress<R>(f: impl FnOnce() -> R) -> R {
        let _guard = Emitting::enter(Origin::Event);
        f()
    }

    /// Returns the context captured by this scope, including inherited fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::Scope;
    /// let file = Scope::current().with("file_id", "F42");
    /// let ids = file.context();
    /// assert_eq!(ids.get("file_id"), Some("F42"));
    /// ```
    pub fn context(&self) -> Context {
        self.0.get(&CONTEXT).cloned().unwrap_or_default()
    }

    /// Returns incoming W3C Trace Context, kept separate from event fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::Scope;
    /// let scope = Scope::current().with("trace_id", "local");
    /// assert!(scope.trace_context().is_none());
    /// ```
    pub fn trace_context(&self) -> Option<&TraceContext> {
        self.0.get(&REMOTE)
    }

    /// Replaces the entire context in a new scope. Use [`with`](Self::with) to change one field.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Scope, Context};
    /// let file = Scope::current().with("file_id", "F42");
    /// let clean = file.with_context(Context::new());
    /// assert!(clean.context().is_empty());
    /// assert_eq!(file.get("file_id"), Some("F42"));
    /// ```
    pub fn with_context(&self, context: Context) -> Self {
        Self(self.0.with(&CONTEXT, context))
    }

    /// Sets the incoming W3C Trace Context in a new scope, or clears it with `None`.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Scope, TraceContext};
    /// let header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    /// let trace = TraceContext::from_headers(header, None).unwrap();
    /// let request = Scope::current().with_trace_context(trace);
    /// assert_eq!(request.trace_context().unwrap().traceparent(), header);
    /// assert!(request.with_trace_context(None).trace_context().is_none());
    /// ```
    pub fn with_trace_context(&self, trace: impl Into<Option<TraceContext>>) -> Self {
        match trace.into() {
            Some(trace) => Self(self.0.with(&REMOTE, trace)),
            None => Self(self.0.without(&REMOTE)),
        }
    }

    /// Routes events in a derived scope through the supplied emitter, preserving the saved IDs.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Scope, Emitter};
    /// fn indexing_scope(file: &Scope, indexer: &Emitter) -> Scope {
    ///     file.with_emitter(indexer)
    /// }
    /// ```
    pub fn with_emitter(&self, emitter: &Emitter) -> Self {
        Self(self.0.with(&EMITTER, emitter.clone()))
    }

    /// Returns a new scope with one context field added or shadowed. Other bindings stay intact.
    ///
    /// ```rust
    /// # use monotelemetry_core::Scope;
    /// let first = Scope::current().with("file_id", "F42");
    /// let second = first.with("file_id", "F43");
    /// assert_eq!(first.get("file_id"), Some("F42"));
    /// assert_eq!(second.get("file_id"), Some("F43"));
    /// ```
    pub fn with(&self, key: impl AsRef<str>, value: impl fmt::Display) -> Self {
        self.with_context(self.context().with(key, value))
    }

    /// Looks up a context value in this snapshot without entering it.
    ///
    /// ```rust
    /// # use monotelemetry_core::Scope;
    /// let file = Scope::current().with("file_id", "F42");
    /// assert_eq!(file.get("file_id"), Some("F42"));
    /// ```
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(&CONTEXT)?.get(key)
    }

    /// Activates this snapshot on the current thread until the guard drops. Keep the guard in a
    /// binding and drop it before `.await`.
    ///
    /// ```rust
    /// # use monotelemetry_core::Scope;
    /// let file = Scope::current().with("file_id", "F42");
    /// {
    ///     let _guard = file.enter();
    ///     assert_eq!(Scope::current().get("file_id"), Some("F42"));
    /// }
    /// assert_eq!(Scope::current().get("file_id"), None);
    /// ```
    pub fn enter(&self) -> ScopeGuard {
        self.0.enter()
    }

    #[doc(hidden)]
    pub fn prepare(&self, name: impl Into<Cow<'static, str>>) -> Option<PendingEvent<'_>> {
        self.emitter()?.prepare(self, name)
    }

    /// Emits with the saved bindings, even outside the scope. Unlike `event!`, this call supplies
    /// no automatic component or code location.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Scope, Body};
    /// fn uploaded(file: &Scope, size: u64) {
    ///     file.emit("file.uploaded", || {
    ///         Body::from([("size_bytes", size.into())])
    ///     });
    /// }
    /// ```
    pub fn emit(&self, name: impl Into<Cow<'static, str>>, body: impl FnOnce() -> Body) {
        if let Some(pending) = self.prepare(name) {
            pending.emit(None, None, body, Timestamp::now(), Origin::Event, None);
        }
    }
}
