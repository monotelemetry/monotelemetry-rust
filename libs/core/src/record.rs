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
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::fmt;
use std::iter::FusedIterator;
use std::sync::Arc;

use serde::Serialize;
use serde::Serializer;
use smallvec::SmallVec;

use crate::Context;
use crate::event::Value;

type InlineFields = [(Cow<'static, str>, Value); 4];

/// Owned JSON fields describing one event.
///
/// ```rust
/// # use monotelemetry_core::event::Body;
/// let mut body = Body::default();
/// body.insert("size_bytes", 4096.into());
/// assert_eq!(body.get("size_bytes").unwrap(), 4096);
/// ```
#[derive(Debug, Clone, Default, Eq)]
pub struct Body(SmallVec<InlineFields>);

impl Body {
    #[inline]
    pub(crate) fn from_unique<const N: usize>(fields: [(&'static str, Value); N]) -> Self {
        let fields = fields.map(|(key, value)| (Cow::Borrowed(key), value));
        let mut body = Self::default();
        if N > body.0.inline_size() {
            return Self(SmallVec::from_vec(Vec::from(fields)));
        }
        body.0.extend(fields);
        body
    }

    /// Borrows a field, returning `None` for a missing key.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes", 4096.into());
    /// assert_eq!(body.get("size_bytes").unwrap().as_u64(), Some(4096));
    /// ```
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    /// Borrows a field for editing without creating a missing key.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes", 4096.into());
    /// if let Some(size) = body.get_mut("size_bytes") {
    ///     *size = 8192.into();
    /// }
    /// assert_eq!(body.get("size_bytes").unwrap(), 8192);
    /// ```
    pub fn get_mut(&mut self, key: &str) -> Option<&mut Value> {
        self.0.iter_mut().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    /// Checks whether the key exists, including fields set to JSON null.
    ///
    /// ```rust
    /// # use monotelemetry_core::{event::Body, event::Value};
    /// let mut body = Body::default();
    /// body.insert("size_bytes", 4096.into());
    /// body.insert("checksum", Value::Null);
    /// assert!(body.contains_key("checksum"));
    /// ```
    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    /// Sets a field and returns its previous value, if any.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes", 4096.into());
    /// let old = body.insert("size_bytes", 8192.into());
    /// assert_eq!(old, Some(4096.into()));
    /// ```
    pub fn insert(&mut self, key: impl Into<Cow<'static, str>>, value: Value) -> Option<Value> {
        let key = key.into();
        if let Some(old) = self.get_mut(&key) {
            return Some(std::mem::replace(old, value));
        }
        self.0.push((key, value));
        None
    }

    /// Removes a field and returns its value.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes", 4096.into());
    /// assert_eq!(body.remove("size_bytes"), Some(4096.into()));
    /// assert!(body.is_empty());
    /// ```
    pub fn remove(&mut self, key: &str) -> Option<Value> {
        let i = self.0.iter().position(|(k, _)| k == key)?;
        Some(self.0.remove(i).1)
    }

    /// Borrows each key and JSON value.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes", 4096.into());
    /// let keys: Vec<_> = body.iter().map(|(key, _)| key).collect();
    /// assert_eq!(keys, ["size_bytes"]);
    /// ```
    #[expect(
        clippy::implied_bounds_in_impls,
        reason = "rustdoc omits the item type on re-exports without an explicit Iterator bound"
    )]
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> + ExactSizeIterator {
        self.0.iter().map(|(k, v)| (k.as_ref(), v))
    }

    /// Borrows each value for editing while keeping the keys.
    ///
    /// ```rust
    /// # use monotelemetry_core::{event::Body, event::Value};
    /// let mut body = Body::default();
    /// body.insert("size_bytes", 4096.into());
    /// for (_, value) in body.iter_mut() {
    ///     *value = Value::Null;
    /// }
    /// assert_eq!(body.get("size_bytes"), Some(&Value::Null));
    /// ```
    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&str, &mut Value)> {
        self.0.iter_mut().map(|(key, value)| (&**key, value))
    }

    /// Keeps matching fields and allows their values to be edited.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Body;
    /// let mut body = Body::from([("pages", 3.into()), ("token", "secret".into())]);
    /// body.retain(|key, _| key != "token");
    /// assert_eq!(body.len(), 1);
    /// ```
    pub fn retain(&mut self, mut keep: impl FnMut(&str, &mut Value) -> bool) {
        self.0.retain(|(key, value)| keep(key, value));
    }

    /// Counts fields on this event.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes", 4096.into());
    /// assert_eq!(body.len(), 1);
    /// ```
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Checks whether the event has any body fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Body;
    /// assert!(Body::default().is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Owned fields yielded by consuming a [`Body`].
#[derive(Clone, Debug)]
pub struct BodyIntoIter(smallvec::IntoIter<InlineFields>);

impl Iterator for BodyIntoIter {
    type Item = (Cow<'static, str>, Value);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next()
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl DoubleEndedIterator for BodyIntoIter {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        self.0.next_back()
    }
}

impl ExactSizeIterator for BodyIntoIter {}
impl FusedIterator for BodyIntoIter {}

impl IntoIterator for Body {
    type Item = (Cow<'static, str>, Value);
    type IntoIter = BodyIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        BodyIntoIter(self.0.into_iter())
    }
}

impl PartialEq for Body {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().all(|(k, v)| other.get(k) == Some(v))
    }
}

impl Serialize for Body {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
}

impl<const N: usize> From<[(&'static str, Value); N]> for Body {
    fn from(fields: [(&'static str, Value); N]) -> Self {
        fields.into_iter().collect()
    }
}

impl<K: Into<Cow<'static, str>>> FromIterator<(K, Value)> for Body {
    fn from_iter<T: IntoIterator<Item = (K, Value)>>(iter: T) -> Self {
        let mut body = Self(iter.into_iter().map(|(key, v)| (key.into(), v)).collect());
        let fields = &mut body.0;
        if fields.is_sorted_by(|a, b| a.0 < b.0) {
            return body;
        }
        if fields.len() <= 16 {
            for i in (0..fields.len()).rev() {
                if fields[i + 1..].iter().any(|(key, _)| *key == fields[i].0) {
                    fields.remove(i);
                }
            }
            return body;
        }
        let mut seen = HashSet::with_capacity(fields.len());
        let mut keep: Vec<_> = fields.iter().rev().map(|(k, _)| seen.insert(k)).collect();
        fields.retain(|_| keep.pop().unwrap());
        body
    }
}

/// Origin fields supplied by the emitter and the call site. Configured fields take precedence over
/// automatic `component` and `code_location` values.
///
/// ```rust
/// # use monotelemetry_core::event::Source;
/// let mut source = Source::default();
/// source.insert("service", "uploads".into());
/// assert_eq!(source.get("service").unwrap(), "uploads");
/// ```
#[derive(Debug, Clone, Default)]
pub struct Source {
    fields: Arc<BTreeMap<Cow<'static, str>, Value>>,
    component: Option<Value>,
    location: Option<Value>,
}

impl Source {
    pub(crate) fn set_defaults(&mut self, component: Option<Value>, location: Option<Value>) {
        if component.is_some() && !self.contains_key("component") {
            self.component = component;
        }
        if location.is_some() && !self.contains_key("code_location") {
            self.location = location;
        }
    }

    /// Borrows a configured or automatic field, including JSON `null`.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Source;
    /// let mut source = Source::default();
    /// source.insert("node", 42.into());
    /// assert_eq!(source.get("node").unwrap().as_u64(), Some(42));
    /// ```
    pub fn get(&self, key: &str) -> Option<&Value> {
        if let Some(value) = self.fields.get(key) {
            return Some(value);
        }
        match key {
            "component" => self.component.as_ref(),
            "code_location" => self.location.as_ref(),
            _ => None,
        }
    }

    /// Borrows a configured or automatic field for editing without creating a missing key.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Source;
    /// let mut source = Source::default();
    /// source.insert("node", "worker-1".into());
    /// if let Some(node) = source.get_mut("node") {
    ///     *node = "redacted".into();
    /// }
    /// assert_eq!(source.get("node").unwrap(), "redacted");
    /// ```
    pub fn get_mut(&mut self, key: &str) -> Option<&mut Value> {
        match key {
            "component" if self.component.is_some() => self.component.as_mut(),
            "code_location" if self.location.is_some() => self.location.as_mut(),
            _ if self.fields.contains_key(key) => Arc::make_mut(&mut self.fields).get_mut(key),
            _ => None,
        }
    }

    /// Checks both configured and automatic fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Source;
    /// let mut source = Source::default();
    /// source.insert("service", "uploads".into());
    /// assert!(source.contains_key("service"));
    /// ```
    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    /// Borrows each source field once, including automatic fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Source;
    /// let mut source = Source::default();
    /// source.insert("service", "uploads".into());
    /// assert_eq!(source.iter().next().unwrap().0, "service");
    /// ```
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.fields
            .iter()
            .map(|(k, v)| (k.as_ref(), v))
            .chain(self.component.as_ref().map(|v| ("component", v)))
            .chain(self.location.as_ref().map(|v| ("code_location", v)))
    }

    /// Borrows each source value for editing, including automatic fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Source;
    /// let mut source = Source::default();
    /// source.insert("region", "EU".into());
    /// for (_, value) in source.iter_mut() {
    ///     if let Some(text) = value.as_str() {
    ///         *value = text.to_ascii_lowercase().into();
    ///     }
    /// }
    /// assert_eq!(source.get("region").unwrap(), "eu");
    /// ```
    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&str, &mut Value)> {
        Arc::make_mut(&mut self.fields)
            .iter_mut()
            .map(|(key, value)| (key.as_ref(), value))
            .chain(self.component.as_mut().map(|v| ("component", v)))
            .chain(self.location.as_mut().map(|v| ("code_location", v)))
    }

    /// Keeps matching fields, including automatic fields, and allows their values to be edited.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Source;
    /// let mut source = Source::default();
    /// source.insert("service", "uploads".into());
    /// source.retain(|key, _| key == "service");
    /// assert!(source.contains_key("service"));
    /// ```
    pub fn retain(&mut self, mut keep: impl FnMut(&str, &mut Value) -> bool) {
        Arc::make_mut(&mut self.fields).retain(|key, value| keep(key, value));
        if self
            .component
            .as_mut()
            .is_some_and(|v| !keep("component", v))
        {
            self.component = None;
        }
        if self
            .location
            .as_mut()
            .is_some_and(|v| !keep("code_location", v))
        {
            self.location = None;
        }
    }

    /// Replaces a configured or automatic value and returns the old value. The new field counts as
    /// configured.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Source;
    /// let mut source = Source::default();
    /// source.insert("service", "uploads".into());
    /// let old = source.insert("service", "indexer".into());
    /// assert_eq!(old, Some("uploads".into()));
    /// ```
    pub fn insert(&mut self, key: impl Into<Cow<'static, str>>, value: Value) -> Option<Value> {
        let key = key.into();
        let automatic = self.take_automatic(&key);
        Arc::make_mut(&mut self.fields)
            .insert(key, value)
            .or(automatic)
    }

    /// Removes a field, including one supplied by the call site.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Source;
    /// let mut source = Source::default();
    /// source.insert("service", "uploads".into());
    /// assert_eq!(source.remove("service"), Some("uploads".into()));
    /// assert!(!source.contains_key("service"));
    /// ```
    pub fn remove(&mut self, key: &str) -> Option<Value> {
        if let Some(value) = self.take_automatic(key) {
            return Some(value);
        }
        if !self.fields.contains_key(key) {
            return None;
        }
        Arc::make_mut(&mut self.fields).remove(key)
    }

    fn take_automatic(&mut self, key: &str) -> Option<Value> {
        match key {
            "component" => self.component.take(),
            "code_location" => self.location.take(),
            _ => None,
        }
    }

    /// Counts configured and automatic fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Source;
    /// let mut source = Source::default();
    /// source.insert("service", "uploads".into());
    /// assert_eq!(source.len(), 1);
    /// ```
    pub fn len(&self) -> usize {
        self.fields.len()
            + usize::from(self.component.is_some())
            + usize::from(self.location.is_some())
    }

    /// Checks whether the source has any fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Source;
    /// assert!(Source::default().is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl PartialEq for Source {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().all(|(k, v)| other.get(k) == Some(v))
    }
}

impl Eq for Source {}

impl<K: Into<Cow<'static, str>>> FromIterator<(K, Value)> for Source {
    fn from_iter<T: IntoIterator<Item = (K, Value)>>(iter: T) -> Self {
        let fields = iter.into_iter().map(|(k, v)| (k.into(), v)).collect();
        Self {
            fields: Arc::new(fields),
            component: None,
            location: None,
        }
    }
}

impl Serialize for Source {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
}

/// An owned record of one occurrence, ready for delivery to a sink.
///
/// ```rust
/// # use monotelemetry_core::{Event, event::Body, event::Source, Scope};
/// let event = Event {
///     time: 0,
///     name: "file.uploaded".into(),
///     body: Body::default(),
///     source: Source::default(),
///     context: Scope::default().with("file_id", "F42").context(),
/// };
/// assert_eq!(event.context.get("file_id"), Some("F42"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Event {
    /// Nanoseconds since the Unix epoch. JSON uses an RFC 3339 UTC timestamp.
    #[serde(serialize_with = "serialize_time")]
    pub time: i64,
    /// The kind of occurrence, shared by events of the same kind.
    pub name: Cow<'static, str>,
    /// Details specific to this occurrence.
    pub body: Body,
    /// Where the event was emitted.
    pub source: Source,
    /// Shared fields captured when the event was emitted.
    pub context: Context,
}

fn serialize_time<S: Serializer>(time: &i64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(&Timestamp(*time))
}

struct Timestamp(i64);

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let time = self.0;
        let seconds = time.div_euclid(1_000_000_000);
        let mut nanos = time.rem_euclid(1_000_000_000);
        let days = seconds.div_euclid(86_400) + 719_468;
        let era = days / 146_097;
        let day = days % 146_097;
        let year = (day - day / 1460 + day / 36_524 - day / 146_096) / 365;
        let ordinal = day - (365 * year + year / 4 - year / 100);
        let march_month = (5 * ordinal + 2) / 153;
        let day = ordinal - (153 * march_month + 2) / 5 + 1;
        let month = (march_month + 2) % 12 + 1;
        let year = era * 400 + year + i64::from(month <= 2);
        let clock = seconds.rem_euclid(86_400);
        let stamp = format_args!(
            "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}",
            clock / 3600,
            clock / 60 % 60,
            clock % 60
        );
        if nanos == 0 {
            return write!(f, "{stamp}Z");
        }
        let mut width = 9;
        while nanos % 10 == 0 {
            nanos /= 10;
            width -= 1;
        }
        write!(f, "{stamp}.{nanos:0width$}Z")
    }
}
