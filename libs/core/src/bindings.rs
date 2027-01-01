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

use scopes::Key;
use scopes::ScopeGuard;

use crate::Context;

static CONTEXT: Key<Context> = Key::new();

/// A snapshot of the current bindings with string-keyed access to event context.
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

impl Scope {
    /// Captures all active bindings. Changes in a derived scope leave this snapshot intact.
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

    /// Activates the entire snapshot, including keys from other libraries. Keys missing
    /// from it stay hidden until the guard drops. Drop the guard before `.await`.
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
}
