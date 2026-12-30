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
use std::iter::FusedIterator;
use std::ops::Index;
use std::ops::IndexMut;
use std::sync::Arc;

use serde::Serialize;
use serde::Serializer;
use serde::ser::SerializeMap as _;
use serde_json::Map;
use serde_json::Value as Json;
use smallvec::SmallVec;

use crate::Context;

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
    /// assert_eq!(body.get("size_bytes").unwrap(), 4096);
    /// ```
    pub fn get(&self, key: &str) -> Option<&Json> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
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
        self.get(key).is_some()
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
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &Json)> {
        self.0.iter().map(|(k, v)| (k.as_ref(), v))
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
}

/// Owned fields yielded by consuming a [`Body`].
#[derive(Clone, Debug)]
pub struct BodyIntoIter(smallvec::IntoIter<InlineFields>);

impl BodyIntoIter {
    /// Borrows the remaining fields in iteration order.
    ///
    /// ```rust
    /// # use monotelemetry_core::Body;
    /// let body = Body::from([("size_bytes", 4096.into())]);
    /// assert_eq!(body.into_iter().as_slice()[0].0, "size_bytes");
    /// ```
    pub fn as_slice(&self) -> &[(Cow<'static, str>, Json)] {
        self.0.as_slice()
    }

    /// Borrows the remaining fields for editing.
    ///
    /// ```rust
    /// # use monotelemetry_core::Body;
    /// let mut fields = Body::from([("size_bytes", 4096.into())]).into_iter();
    /// fields.as_mut_slice()[0].1 = 8192.into();
    /// assert_eq!(fields.next().unwrap().1, 8192);
    /// ```
    pub fn as_mut_slice(&mut self) -> &mut [(Cow<'static, str>, Json)] {
        self.0.as_mut_slice()
    }
}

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
        self.get(key).expect("missing body key")
    }
}

impl IndexMut<&str> for Body {
    fn index_mut(&mut self, key: &str) -> &mut Json {
        self.get_mut(key).expect("missing body key")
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

impl From<Map<String, Json>> for Body {
    fn from(map: Map<String, Json>) -> Self {
        Self(map.into_iter().map(|(k, v)| (Cow::Owned(k), v)).collect())
    }
}

/// Origin fields supplied by the emitter and the call site. Configured fields take precedence over
/// automatic `component` and `code_location` values.
///
/// ```rust
/// # use monotelemetry_core::Source;
/// let mut source = Source::default();
/// source.insert("service".into(), "uploads".into());
/// assert_eq!(source.get_str("service"), Some("uploads"));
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

    /// Borrows a string field, returning `None` for missing or non-string values.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
    /// assert_eq!(source.get_str("service"), Some("uploads"));
    /// ```
    pub fn get_str(&self, key: &str) -> Option<&str> {
        match key {
            "component" if self.component.is_some() => self.component.as_deref(),
            "code_location" if self.location.is_some() => self.location.as_deref(),
            _ => self.fields.get(key)?.as_str(),
        }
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
        self.fields.contains_key(key) || self.callsite().any(|(k, _)| k == key)
    }

    /// Yields only automatically captured fields. A configured field with the same name is
    /// excluded.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
    /// source.insert("component".into(), "files".into());
    /// assert_eq!(source.callsite().count(), 0);
    /// ```
    pub fn callsite(&self) -> impl Iterator<Item = (&'static str, &Cow<'static, str>)> {
        self.component
            .as_ref()
            .map(|v| ("component", v))
            .into_iter()
            .chain(self.location.as_ref().map(|v| ("code_location", v)))
    }

    /// Counts configured and automatic fields together.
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

    /// Returns whether both configured and automatic fields are absent.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// assert!(Source::default().is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.len() == 0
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
    pub fn insert(&mut self, key: String, value: Json) -> Option<Json> {
        let old = self.remove(&key);
        Arc::make_mut(&mut self.fields).insert(key, value);
        old
    }

    /// Removes a field, including one supplied by the call site.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
    /// assert_eq!(source.remove("service"), Some("uploads".into()));
    /// assert!(source.is_empty());
    /// ```
    pub fn remove(&mut self, key: &str) -> Option<Json> {
        let text = match key {
            "component" => self.component.take(),
            "code_location" => self.location.take(),
            _ => None,
        };
        if let Some(text) = text {
            return Some(Json::String(text.into_owned()));
        }
        Arc::make_mut(&mut self.fields).remove(key)
    }

    /// Borrows the configured JSON fields, excluding automatic call-site fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
    /// assert_eq!(source.configured_fields()["service"], "uploads");
    /// ```
    pub fn configured_fields(&self) -> &Map<String, Json> {
        &self.fields
    }

    /// Allows changes to configured values without touching automatic call-site fields.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
    /// for value in source.configured_values_mut() {
    ///     *value = "redacted".into();
    /// }
    /// assert_eq!(source.get_str("service"), Some("redacted"));
    /// ```
    pub fn configured_values_mut(&mut self) -> impl Iterator<Item = &mut Json> {
        Arc::make_mut(&mut self.fields).values_mut()
    }
}

impl PartialEq for Source {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self.fields.iter().all(|(key, value)| match value {
                Json::String(text) => other.get_str(key) == Some(text),
                _ => other.fields.get(key) == Some(value),
            })
            && self
                .callsite()
                .all(|(key, value)| other.get_str(key) == Some(value))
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
        let mut map = serializer.serialize_map(Some(self.len()))?;
        for (k, v) in self.fields.iter() {
            map.serialize_entry(k, v)?;
        }
        for (key, value) in self.callsite() {
            map.serialize_entry(key, value)?;
        }
        map.end()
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

fn serialize_time<S: Serializer>(time: &i64, serializer: S) -> Result<S::Ok, S::Error> {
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
        return serializer.collect_str(&format_args!("{stamp}Z"));
    }
    let mut width = 9;
    while nanos % 10 == 0 {
        nanos /= 10;
        width -= 1;
    }
    serializer.collect_str(&format_args!("{stamp}.{nanos:0width$}Z"))
}

impl Event {
    /// Estimates the in-memory size in bytes for queue limits. The encoded size can differ.
    ///
    /// ```rust
    /// # use monotelemetry_core::Event;
    /// fn fits_budget(event: &Event, available: usize) -> bool {
    ///     event.estimated_size() <= available
    /// }
    /// ```
    pub fn estimated_size(&self) -> usize {
        fn heap(value: &Json) -> usize {
            match value {
                Json::String(text) => text.capacity(),
                Json::Array(items) => {
                    items.capacity() * size_of::<Json>() + items.iter().map(heap).sum::<usize>()
                }
                Json::Object(map) => fields(map),
                _ => 0,
            }
        }
        fn fields(map: &Map<String, Json>) -> usize {
            map.iter()
                .map(|(k, v)| size_of::<(String, Json)>() + k.capacity() + heap(v))
                .sum()
        }
        let mut bytes = size_of::<Self>();
        if let Cow::Owned(name) = &self.name {
            bytes += name.capacity();
        }
        if self.body.0.spilled() {
            bytes += self.body.0.capacity() * size_of::<(Cow<'static, str>, Json)>();
        }
        for (key, value) in &self.body.0 {
            if let Cow::Owned(k) = key {
                bytes += k.capacity();
            }
            bytes += heap(value);
        }
        for text in [
            self.source.component.as_ref(),
            self.source.location.as_ref(),
        ] {
            if let Some(Cow::Owned(s)) = text {
                bytes += s.capacity();
            }
        }
        bytes += fields(&self.source.fields);
        for (k, v) in &self.context {
            bytes += k.len() + v.len() + size_of::<(String, String)>();
        }
        bytes
    }
}
