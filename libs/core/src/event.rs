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
use std::collections::HashSet;
use std::fmt;
use std::iter::FusedIterator;
use std::ops::Index;
use std::sync::Arc;

use serde::Serialize;
use serde::Serializer;
use serde_json::Map;
use serde_json::Value as Json;
use smallvec::SmallVec;

use crate::Context;
use crate::ValueRef;

type InlineFields = [(Cow<'static, str>, Json); 4];

/// Owned JSON fields describing one event. Indexing a missing field panics. Use [`get`](Self::get)
/// for optional fields.
///
/// ```rust
/// # use monotelemetry_core::Body;
/// let mut body = Body::default();
/// body.insert("size_bytes".into(), 4096.into());
/// assert_eq!(body["size_bytes"], 4096);
/// ```
#[derive(Debug, Clone, Default, Eq)]
pub struct Body(SmallVec<InlineFields>);

impl Body {
    #[inline]
    pub(crate) fn from_static<const N: usize>(fields: [(Cow<'static, str>, Json); N]) -> Self {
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
    /// # use monotelemetry_core::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes".into(), 4096.into());
    /// assert_eq!(body.get("size_bytes").unwrap().as_u64(), Some(4096));
    /// ```
    pub fn get(&self, key: &str) -> Option<ValueRef<'_>> {
        self.lookup(key).map(ValueRef::from)
    }

    /// Borrows a field for editing without creating a missing key.
    ///
    /// ```rust
    /// # use monotelemetry_core::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes".into(), 4096.into());
    /// if let Some(size) = body.get_mut("size_bytes") {
    ///     *size = 8192.into();
    /// }
    /// assert_eq!(body["size_bytes"], 8192);
    /// ```
    pub fn get_mut(&mut self, key: &str) -> Option<&mut Json> {
        self.0.iter_mut().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    /// Checks whether the key exists, including fields set to JSON null.
    ///
    /// ```rust
    /// # use monotelemetry_core::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes".into(), 4096.into());
    /// body.insert("checksum".into(), serde_json::Value::Null);
    /// assert!(body.contains_key("checksum"));
    /// ```
    pub fn contains_key(&self, key: &str) -> bool {
        self.lookup(key).is_some()
    }

    /// Sets a field and returns its previous value, if any.
    ///
    /// ```rust
    /// # use monotelemetry_core::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes".into(), 4096.into());
    /// let old = body.insert("size_bytes".into(), 8192.into());
    /// assert_eq!(old, Some(4096.into()));
    /// ```
    pub fn insert(&mut self, key: Cow<'static, str>, value: Json) -> Option<Json> {
        if let Some(old) = self.get_mut(&key) {
            return Some(std::mem::replace(old, value));
        }
        self.0.push((key, value));
        None
    }

    /// Removes a field and returns its value.
    ///
    /// ```rust
    /// # use monotelemetry_core::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes".into(), 4096.into());
    /// assert_eq!(body.remove("size_bytes"), Some(4096.into()));
    /// assert!(body.is_empty());
    /// ```
    pub fn remove(&mut self, key: &str) -> Option<Json> {
        let i = self.0.iter().position(|(k, _)| k == key)?;
        Some(self.0.remove(i).1)
    }

    /// Borrows each key and JSON value.
    ///
    /// ```rust
    /// # use monotelemetry_core::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes".into(), 4096.into());
    /// let keys: Vec<_> = body.iter().map(|(key, _)| key).collect();
    /// assert_eq!(keys, ["size_bytes"]);
    /// ```
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, ValueRef<'_>)> {
        self.0.iter().map(|(k, v)| (k.as_ref(), ValueRef::from(v)))
    }

    /// Borrows each value for editing while keeping the keys.
    ///
    /// ```rust
    /// # use monotelemetry_core::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes".into(), 4096.into());
    /// for value in body.values_mut() {
    ///     *value = serde_json::Value::Null;
    /// }
    /// assert!(body["size_bytes"].is_null());
    /// ```
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut Json> {
        self.0.iter_mut().map(|(_, v)| v)
    }

    /// Counts fields on this event.
    ///
    /// ```rust
    /// # use monotelemetry_core::Body;
    /// let mut body = Body::default();
    /// body.insert("size_bytes".into(), 4096.into());
    /// assert_eq!(body.len(), 1);
    /// ```
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Checks whether the event has any body fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::Body;
    /// assert!(Body::default().is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn lookup(&self, key: &str) -> Option<&Json> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }
}

/// Owned fields yielded by consuming a [`Body`].
#[derive(Clone, Debug)]
pub struct BodyIntoIter(smallvec::IntoIter<InlineFields>);

impl Iterator for BodyIntoIter {
    type Item = (Cow<'static, str>, Json);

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
    type Item = (Cow<'static, str>, Json);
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

impl Index<&str> for Body {
    type Output = Json;
    fn index(&self, key: &str) -> &Json {
        self.lookup(key).expect("missing body key")
    }
}

impl Serialize for Body {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
}

impl<const N: usize> From<[(&'static str, Json); N]> for Body {
    fn from(fields: [(&'static str, Json); N]) -> Self {
        fields.into_iter().collect()
    }
}

impl<K: Into<Cow<'static, str>>> FromIterator<(K, Json)> for Body {
    fn from_iter<T: IntoIterator<Item = (K, Json)>>(iter: T) -> Self {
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
/// # use monotelemetry_core::Source;
/// let mut source = Source::default();
/// source.insert("service".into(), "uploads".into());
/// assert_eq!(source.get("service").unwrap(), "uploads");
/// ```
#[derive(Debug, Clone, Default)]
pub struct Source {
    fields: Arc<Map<String, Json>>,
    component: Option<Cow<'static, str>>,
    location: Option<Cow<'static, str>>,
}

impl Source {
    pub(crate) fn at(
        fields: &Arc<Map<String, Json>>,
        component: Option<Cow<'static, str>>,
        location: Option<Cow<'static, str>>,
    ) -> Self {
        Self {
            fields: fields.clone(),
            component: component.filter(|_| !fields.contains_key("component")),
            location: location.filter(|_| !fields.contains_key("code_location")),
        }
    }

    /// Borrows a configured or automatic field, including JSON `null`.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("node".into(), 42.into());
    /// assert_eq!(source.get("node").unwrap().as_u64(), Some(42));
    /// ```
    pub fn get(&self, key: &str) -> Option<ValueRef<'_>> {
        if let Some(value) = self.fields.get(key) {
            return Some(ValueRef::from(value));
        }
        match key {
            "component" => self.component.as_ref().map(ValueRef::origin),
            "code_location" => self.location.as_ref().map(ValueRef::origin),
            _ => None,
        }
    }

    /// Borrows a configured or automatic field for editing without creating a missing key.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("node".into(), "worker-1".into());
    /// if let Some(node) = source.get_mut("node") {
    ///     *node = "redacted".into();
    /// }
    /// assert_eq!(source.get("node").unwrap(), "redacted");
    /// ```
    pub fn get_mut(&mut self, key: &str) -> Option<&mut Json> {
        if let Some(value) = self.take_automatic(key) {
            return Some(Arc::make_mut(&mut self.fields).entry(key).or_insert(value));
        }
        if !self.fields.contains_key(key) {
            return None;
        }
        Arc::make_mut(&mut self.fields).get_mut(key)
    }

    /// Checks both configured and automatic fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
    /// assert!(source.contains_key("service"));
    /// ```
    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    /// Borrows each source field once, including automatic fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
    /// assert_eq!(source.iter().next().unwrap().0, "service");
    /// ```
    pub fn iter(&self) -> impl Iterator<Item = (&str, ValueRef<'_>)> {
        self.fields
            .iter()
            .map(|(k, v)| (k.as_str(), ValueRef::from(v)))
            .chain(
                self.component
                    .as_ref()
                    .map(|v| ("component", ValueRef::origin(v))),
            )
            .chain(
                self.location
                    .as_ref()
                    .map(|v| ("code_location", ValueRef::origin(v))),
            )
    }

    /// Borrows each source value for editing, including automatic fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("region".into(), "EU".into());
    /// for value in source.values_mut() {
    ///     if let serde_json::Value::String(text) = value {
    ///         text.make_ascii_lowercase();
    ///     }
    /// }
    /// assert_eq!(source.get("region").unwrap(), "eu");
    /// ```
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut Json> {
        for key in ["component", "code_location"] {
            if let Some(value) = self.take_automatic(key) {
                Arc::make_mut(&mut self.fields).insert(key.to_owned(), value);
            }
        }
        Arc::make_mut(&mut self.fields).values_mut()
    }

    /// Replaces a configured or automatic value and returns the old value. The new field counts as
    /// configured.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
    /// let old = source.insert("service".into(), "indexer".into());
    /// assert_eq!(old, Some("uploads".into()));
    /// ```
    pub fn insert(&mut self, key: Cow<'static, str>, value: Json) -> Option<Json> {
        let automatic = self.take_automatic(&key);
        Arc::make_mut(&mut self.fields)
            .insert(key.into_owned(), value)
            .or(automatic)
    }

    /// Removes a field, including one supplied by the call site.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
    /// assert_eq!(source.remove("service"), Some("uploads".into()));
    /// assert!(!source.contains_key("service"));
    /// ```
    pub fn remove(&mut self, key: &str) -> Option<Json> {
        if let Some(value) = self.take_automatic(key) {
            return Some(value);
        }
        if !self.fields.contains_key(key) {
            return None;
        }
        Arc::make_mut(&mut self.fields).remove(key)
    }

    fn take_automatic(&mut self, key: &str) -> Option<Json> {
        let value = match key {
            "component" => self.component.take(),
            "code_location" => self.location.take(),
            _ => None,
        }?;
        Some(Json::String(value.into_owned()))
    }

    /// Counts configured and automatic fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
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
    /// # use monotelemetry_core::Source;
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

impl From<Map<String, Json>> for Source {
    fn from(fields: Map<String, Json>) -> Self {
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
/// # use monotelemetry_core::{Event, Body, Source, Context};
/// let event = Event {
///     time: 0,
///     name: "file.uploaded".into(),
///     body: Body::default(),
///     source: Source::default(),
///     context: Context::new().with("file_id", "F42"),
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

#[doc(hidden)]
pub fn estimated_size(event: &Event) -> usize {
    fn heap(value: &Json) -> usize {
        match value {
            Json::String(text) => text.capacity(),
            Json::Array(items) => {
                items.capacity() * size_of::<Json>() + items.iter().map(heap).sum::<usize>()
            }
            Json::Object(map) => map
                .iter()
                .map(|(k, v)| size_of::<(String, Json)>() + k.capacity() + heap(v))
                .sum(),
            _ => 0,
        }
    }

    let mut bytes = size_of::<Event>() + event.name.len();
    for (key, value) in &event.body.0 {
        bytes += size_of::<(String, Json)>() + key.len() + heap(value);
    }
    for (key, value) in event.source.fields.iter() {
        bytes += size_of::<(String, Json)>() + key.len() + heap(value);
    }
    for field in [&event.source.component, &event.source.location] {
        if let Some(Cow::Owned(value)) = field {
            bytes += value.capacity();
        }
    }
    for (key, value) in event.context.iter() {
        bytes += key.len() + value.len() + size_of::<(String, String)>();
    }
    bytes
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
