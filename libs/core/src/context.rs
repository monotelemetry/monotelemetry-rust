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

    /// Captures the active context, or an empty one when no fields are bound.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let _guard = Context::new().with("file_id", "F42").bind();
    /// assert_eq!(Context::current().get("file_id"), Some("F42"));
    /// ```
    pub fn current() -> Self {
        CONTEXT.get().unwrap_or_default()
    }

    /// Replaces only the current context until the guard drops. Start from `Context::current()` to
    /// retain inherited IDs. Drop the guard before `.await`.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let ids = Context::current().with("file_id", "F42");
    /// {
    ///     let _file = ids.bind();
    ///     assert_eq!(Context::current(), ids);
    /// }
    /// assert!(Context::current().is_empty());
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
        self.into_iter()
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

impl<K, V> FromIterator<(K, V)> for Context
where
    K: Into<Cow<'static, str>>,
    V: Into<Cow<'static, str>>,
{
    fn from_iter<I: IntoIterator<Item = (K, V)>>(pairs: I) -> Self {
        Self::from(Baggage::from_iter(pairs))
    }
}

/// Borrowed fields yielded by iterating over a [`Context`].
#[derive(Clone, Debug)]
pub struct ContextIter<'a>(baggage::Iter<'a>);

impl<'a> Iterator for ContextIter<'a> {
    type Item = (&'a str, &'a str);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next()
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for ContextIter<'_> {}

impl<'a> IntoIterator for &'a Context {
    type Item = (&'a str, &'a str);
    type IntoIter = ContextIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        ContextIter(self.0.iter())
    }
}
