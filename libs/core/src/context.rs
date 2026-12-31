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

use baggage::Baggage;
use scopes::ScopeGuard;
use serde::Serialize;

use crate::scope::CONTEXT;

/// Shared string fields that related events inherit. A field added here can also travel to other
/// services through installed middleware.
///
/// ```rust
/// # use monotelemetry_core::Context;
/// let project = Context::new().with("project_id", "P7");
/// let file = project.clone().with("file_id", "F42");
/// assert_eq!(file.get("project_id"), Some("P7"));
/// assert_eq!(project.get("file_id"), None);
/// ```
#[derive(Clone, Default, Serialize)]
#[serde(transparent)]
#[must_use = "Bind the returned context to a scope."]
pub struct Context(Baggage);

impl Context {
    /// Creates an empty context, independent of the active scope.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let ids = Context::new();
    /// assert!(ids.is_empty());
    /// ```
    pub const fn new() -> Self {
        Self(Baggage::new())
    }

    /// Replaces only the current context until the guard drops. Start from
    /// `Scope::current().context()` to retain inherited IDs. Drop the guard before `.await`.
    ///
    /// ```rust
    /// # use monotelemetry_core::Scope;
    /// let ids = Scope::current().context().with("file_id", "F42");
    /// {
    ///     let _file = ids.bind();
    ///     assert_eq!(Scope::current().context(), ids);
    /// }
    /// assert!(Scope::current().context().is_empty());
    /// ```
    pub fn bind(&self) -> ScopeGuard {
        CONTEXT.bind(self.clone())
    }

    /// Adds or replaces a field using the displayed value. An empty key is ignored.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let ids = Context::new().with("attempt", 1).with("attempt", 2);
    /// assert_eq!(ids.get("attempt"), Some("2"));
    /// ```
    pub fn with(self, key: impl AsRef<str>, value: impl fmt::Display) -> Self {
        if key.as_ref().is_empty() {
            return self;
        }
        Self(self.0.with(key, value))
    }

    pub(crate) fn overlay(mut self, fields: &Self) -> Self {
        self.0.extend_from(&fields.0);
        self
    }

    /// Looks up a case-sensitive key. An empty value is distinct from a missing key.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let ids = Context::new().with("region", "");
    /// assert_eq!(ids.get("region"), Some(""));
    /// assert_eq!(ids.get("Region"), None);
    /// ```
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key)
    }

    /// Checks whether a context key is present, including empty strings.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// assert!(Context::new().with("region", "").contains_key("region"));
    /// ```
    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    /// Sets a string field and returns its previous value. Replacing a field clears its
    /// Baggage properties. An empty key is ignored.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let mut ids = Context::new().with("file_id", "F42");
    /// let old = ids.insert("file_id".into(), "F43".into());
    /// assert_eq!(old.as_deref(), Some("F42"));
    /// assert_eq!(ids.get("file_id"), Some("F43"));
    /// ```
    pub fn insert(
        &mut self,
        key: Cow<'static, str>,
        value: Cow<'static, str>,
    ) -> Option<Cow<'static, str>> {
        if key.is_empty() {
            return None;
        }
        self.0.insert(key, value)
    }

    /// Removes a field and its Baggage properties, returning the previous value.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let mut ids = Context::new().with("user_id", "U7");
    /// assert_eq!(ids.remove("user_id").as_deref(), Some("U7"));
    /// assert!(ids.is_empty());
    /// ```
    pub fn remove(&mut self, key: &str) -> Option<Cow<'static, str>> {
        self.0.remove(key)
    }

    /// Counts distinct context keys.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let ids = Context::new().with("file_id", "F42").with("file_id", "F43");
    /// assert_eq!(ids.len(), 1);
    /// ```
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns whether the context has no fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// assert!(!Context::new().with("file_id", "F42").is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Yields each key and its string value.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let ids = Context::new().with("file_id", "F42");
    /// assert_eq!(ids.iter().next(), Some(("file_id", "F42")));
    /// ```
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &str)> {
        self.0.iter()
    }
}

impl fmt::Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl PartialEq for Context {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self
                .iter()
                .all(|(key, value)| other.get(key) == Some(value))
    }
}

impl Eq for Context {}

impl From<Baggage> for Context {
    fn from(mut value: Baggage) -> Self {
        value.remove("");
        Self(value)
    }
}

impl From<Context> for Baggage {
    fn from(value: Context) -> Self {
        value.0
    }
}
