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
use scopes::Binding;
use scopes::Scope;
use serde::Serialize;

/// Shared string fields that related events inherit. A field added here can also travel to other
/// services through installed middleware. Use `Scope::bind(context)` for a synchronous block,
/// `work.bind(context)` for a task or `base.with(context)` for a snapshot. Each replaces only
/// the shared fields, keeping the emitter and other bindings intact.
/// Equality compares keys and values, ignoring order and Baggage properties.
/// Reading a directly bound Baggage preserves all its keys, including empty ones.
///
/// ```rust
/// # use monotelemetry_core::Context;
/// let mut project = Context::default();
/// project.insert("project_id", "P7");
/// let mut file = project.clone();
/// file.insert("file_id", "F42");
/// assert_eq!(file.get("project_id"), Some("P7"));
/// assert_eq!(project.get("file_id"), None);
/// ```
#[derive(Clone, Default, Serialize)]
#[serde(transparent)]
pub struct Context(Baggage);

impl Context {
    /// Copies the active shared fields, including their Baggage properties.
    ///
    /// ```rust
    /// # use monotelemetry_core as monotelemetry;
    /// use monotelemetry::Context;
    /// use monotelemetry::Scope;
    /// let _file = Scope::bind(Context::current().with("file_id", "F42"));
    /// assert_eq!(Context::current().get("file_id"), Some("F42"));
    /// ```
    pub fn current() -> Self {
        Self(Baggage::current().unwrap_or_default())
    }

    /// Copies the fields and Baggage properties in `scope`, or returns an empty context if unbound.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Context, Scope};
    /// let request = Scope::new().with(Context::from_iter([("project_id", "P7")]));
    /// let file = Context::from_scope(&request).with("file_id", "F42");
    /// assert_eq!(file.get("project_id"), Some("P7"));
    /// assert_eq!(Context::from_scope(&request).get("file_id"), None);
    /// ```
    pub fn from_scope(scope: &Scope) -> Self {
        Self(Baggage::from_scope(scope).cloned().unwrap_or_default())
    }

    /// Adds or replaces a field using its `Display` representation. Empty keys are ignored.
    /// Replacing a field clears its Baggage properties.
    ///
    /// ```rust
    /// # use monotelemetry_core as monotelemetry;
    /// use monotelemetry::Context;
    /// let file = Context::current().with("file_id", 42);
    /// assert_eq!(file.get("file_id"), Some("42"));
    /// ```
    #[must_use = "Use the returned context to keep the field."]
    pub fn with(self, key: impl AsRef<str>, value: impl fmt::Display) -> Self {
        if key.as_ref().is_empty() {
            return self;
        }
        Self(self.0.with(key, value))
    }

    /// Looks up a case-sensitive key. An empty value is distinct from a missing key.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let mut ids = Context::default();
    /// ids.insert("region", "");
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
    /// let mut ids = Context::default();
    /// ids.insert("region", "");
    /// assert!(ids.contains_key("region"));
    /// ```
    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    /// Sets a string field and returns its previous value. Replacing a field clears its
    /// Baggage properties. An empty key is ignored.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let mut ids = Context::default();
    /// ids.insert("file_id", "F42");
    /// let old = ids.insert("file_id", "F43");
    /// assert_eq!(old.as_deref(), Some("F42"));
    /// assert_eq!(ids.get("file_id"), Some("F43"));
    /// ```
    pub fn insert(
        &mut self,
        key: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) -> Option<Cow<'static, str>> {
        let key = key.into();
        if key.is_empty() {
            return None;
        }
        self.0.insert(key, value)
    }

    /// Removes a field and its Baggage properties, returning the previous value.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let mut ids = Context::default();
    /// ids.insert("user_id", "U7");
    /// assert_eq!(ids.remove("user_id").as_deref(), Some("U7"));
    /// assert!(ids.is_empty());
    /// ```
    pub fn remove(&mut self, key: &str) -> Option<Cow<'static, str>> {
        self.0.remove(key)
    }

    /// Keeps matching IDs and their Baggage properties.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let mut ids = Context::default();
    /// ids.insert("user_id", "U7");
    /// ids.retain(|name, _| name != "user_id");
    /// assert!(ids.is_empty());
    /// ```
    pub fn retain(&mut self, keep: impl FnMut(&str, &str) -> bool) {
        self.0.retain(keep);
    }

    /// Counts distinct context keys.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let mut ids = Context::default();
    /// ids.insert("file_id", "F42");
    /// ids.insert("file_id", "F43");
    /// assert_eq!(ids.len(), 1);
    /// ```
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns whether the context has no fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// assert!(Context::default().is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Yields each key and its string value.
    ///
    /// ```rust
    /// # use monotelemetry_core::Context;
    /// let mut ids = Context::default();
    /// ids.insert("file_id", "F42");
    /// assert_eq!(ids.iter().next(), Some(("file_id", "F42")));
    /// ```
    #[expect(
        clippy::implied_bounds_in_impls,
        reason = "rustdoc omits the item type on re-exports without an explicit Iterator bound"
    )]
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> + ExactSizeIterator {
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

/// Collects fields into a new context, skipping empty keys.
///
/// ```rust
/// # use monotelemetry_core as monotelemetry;
/// use monotelemetry::Context;
///
/// let context = Context::from_iter([("", "ignored"), ("file_id", "F42")]);
/// assert_eq!(context.len(), 1);
/// assert_eq!(context.get("file_id"), Some("F42"));
/// ```
impl<K, V> FromIterator<(K, V)> for Context
where
    K: Into<Cow<'static, str>>,
    V: Into<Cow<'static, str>>,
{
    fn from_iter<T: IntoIterator<Item = (K, V)>>(pairs: T) -> Self {
        let fields = pairs
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .filter(|(key, _)| !key.is_empty());
        Self(Baggage::from_iter(fields))
    }
}

impl From<Context> for Binding {
    fn from(context: Context) -> Self {
        context.0.into()
    }
}
