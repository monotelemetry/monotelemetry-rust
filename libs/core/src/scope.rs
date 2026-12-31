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
use std::cell::Cell;
use std::fmt;

use scopes::Key;
use scopes::ScopeGuard;

use crate::Body;
use crate::Context;
use crate::emitter::EmitterHandle;
use crate::emitter::GLOBAL;
use crate::emitter::PendingEvent;

static CONTEXT: Key<Context> = Key::new();
pub static EMITTER: Key<EmitterHandle> = Key::new();

thread_local! {
    static EMITTING: Cell<bool> = const { Cell::new(false) };
}

pub(crate) struct Emitting;

impl Emitting {
    pub fn enter() -> Option<Self> {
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

/// A snapshot of the current bindings, including context and a local emitter.
///
/// Derive a scope for related work. Use [`enter`](Self::enter) for synchronous code or
/// [`ScopedExt`](crate::ScopedExt) for a future or stream. A new task needs an explicit binding.
///
/// ```rust
/// # use monotelemetry_core::Scope;
/// # use monotelemetry_core::ScopedExt;
///
/// let file = Scope::current().with("file_id", "F42");
/// let work = async { assert_eq!(Scope::current().get("file_id"), Some("F42")) };
/// let task = work.in_scope(file);
/// ```
#[derive(Clone, Default)]
#[must_use = "Enter the returned scope or bind it to work."]
pub struct Scope(pub(crate) scopes::Scope);

impl From<Scope> for scopes::Scope {
    fn from(value: Scope) -> Self {
        value.0
    }
}

impl EmitterHandle {
    pub fn scope(&self) -> Scope {
        Scope(scopes::Scope::current().with(&EMITTER, self.clone()))
    }
}

#[doc(hidden)]
pub fn suppress<R>(f: impl FnOnce() -> R) -> R {
    let _guard = Emitting::enter();
    f()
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

    /// Replaces the entire context in a new scope. Use [`with`](Self::with) to change one field.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Scope, Context};
    /// let file = Scope::current().with("file_id", "F42");
    /// let clean = file.with_context(Context::default());
    /// assert!(clean.context().is_empty());
    /// assert_eq!(file.get("file_id"), Some("F42"));
    /// ```
    pub fn with_context(&self, context: Context) -> Self {
        Self(self.0.with(&CONTEXT, context))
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
        let emitter = self.0.get(&EMITTER).or_else(|| GLOBAL.get())?;
        emitter.prepare(self, name)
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
    pub fn emit(&self, name: &'static str, body: impl FnOnce() -> Body) {
        if let Some(pending) = self.prepare(name) {
            pending.emit(None, None, |_, _| body());
        }
    }
}
