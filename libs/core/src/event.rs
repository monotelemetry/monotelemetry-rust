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
use std::collections::HashMap;
use std::ops::Index;
use std::ops::IndexMut;
use std::sync::Arc;

use serde::Deserialize;
use serde::Serialize;
use serde::Serializer;
use serde::ser::SerializeMap as _;
use serde_json::Map;
use serde_json::Value as Json;
use smallvec::SmallVec;

use crate::Context;
use crate::Timestamp;
use crate::Value;

/// Borrowed key-value pairs for [`Scope::emit`](crate::Scope::emit). When a key repeats, the last
/// value is recorded.
///
/// ```rust
/// # use monotelemetry_core::{Fields, Value};
/// let fields = Fields(&[("size_bytes", Value::Uint(4096))]);
/// assert_eq!(fields.len(), 1);
/// ```
#[derive(Clone, Copy, Default)]
pub struct Fields<'a>(pub &'a [(&'a str, Value<'a>)]);

impl<'a> Fields<'a> {
    /// Finds the last occurrence of a key.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Fields, Value};
    /// let fields = Fields(&[("size", Value::Uint(1)), ("size", Value::Uint(2))]);
    /// assert_eq!(fields.get("size").unwrap().as_u64(), Some(2));
    /// ```
    pub fn get(self, key: &str) -> Option<Value<'a>> {
        self.0
            .iter()
            .rev()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| *v)
    }

    /// Visits entries in input order, including duplicates.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Fields, Value};
    /// let fields = Fields(&[("size", Value::Uint(1)), ("size", Value::Uint(2))]);
    /// let sizes: Vec<_> = fields.iter().filter_map(|(_, v)| v.as_u64()).collect();
    /// assert_eq!(sizes, [1, 2]);
    /// ```
    pub fn iter(self) -> impl ExactSizeIterator<Item = (&'a str, Value<'a>)> {
        self.0.iter().copied()
    }

    /// Visits only the last occurrence of each key, in input order.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Fields, Value};
    /// let fields = Fields(&[("size", Value::Uint(1)), ("size", Value::Uint(2))]);
    /// assert_eq!(fields.unique().count(), 1);
    /// assert_eq!(fields.unique().next().unwrap().1.as_u64(), Some(2));
    /// ```
    #[inline]
    pub fn unique(self) -> impl Iterator<Item = (&'a str, Value<'a>)> {
        const LINEAR_LIMIT: usize = 16;
        let shadowed = (self.len() > LINEAR_LIMIT).then(|| self.shadowed());
        self.0
            .iter()
            .enumerate()
            .filter_map(move |(index, &(key, value))| {
                let skip = match &shadowed {
                    Some(mask) => mask[index],
                    None => self.0[index + 1..].iter().any(|(next, _)| *next == key),
                };
                (!skip).then_some((key, value))
            })
    }

    #[cold]
    fn shadowed(self) -> Box<[bool]> {
        let mut last = HashMap::with_capacity(self.len());
        let mut mask = vec![false; self.len()];
        for (index, &(key, _)) in self.0.iter().enumerate() {
            if let Some(previous) = last.insert(key, index) {
                mask[previous] = true;
            }
        }
        mask.into_boxed_slice()
    }

    fn to_map(self) -> serde_json::Map<String, serde_json::Value> {
        self.unique()
            .map(|(key, value)| (key.to_owned(), value.to_owned_value()))
            .collect()
    }

    /// Counts all entries, including duplicate keys.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Fields, Value};
    /// let fields = Fields(&[("size", Value::Uint(1)), ("size", Value::Uint(2))]);
    /// assert_eq!(fields.len(), 2);
    /// ```
    pub fn len(self) -> usize {
        self.0.len()
    }

    /// Returns whether there are no entries.
    ///
    /// ```rust
    /// # use monotelemetry_core::Fields;
    /// assert!(Fields(&[]).is_empty());
    /// ```
    pub fn is_empty(self) -> bool {
        self.0.is_empty()
    }
}

impl Serialize for Fields<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        for (key, value) in self.unique() {
            map.serialize_entry(key, &value)?;
        }
        map.end()
    }
}

/// Owned JSON fields describing one event. Indexing a missing field panics. Use [`get`](Self::get)
/// for optional fields.
///
/// ```rust
/// # use monotelemetry_core::Body;
/// let mut body = Body::default();
/// body.insert("size_bytes".into(), 4096.into());
/// assert_eq!(body["size_bytes"], 4096);
/// ```
#[derive(Debug, Clone, Default, Deserialize, Eq)]
#[serde(from = "Map<String, Json>")]
pub struct Body(SmallVec<[(Cow<'static, str>, Json); 4]>);

impl Body {
    pub(crate) fn from_static(fields: &[(&'static str, Value<'_>)]) -> Self {
        Self(
            fields
                .iter()
                .map(|&(key, value)| (Cow::Borrowed(key), value.to_owned_value()))
                .collect(),
        )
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

impl IntoIterator for Body {
    type Item = (Cow<'static, str>, Json);
    type IntoIter = smallvec::IntoIter<[(Cow<'static, str>, Json); 4]>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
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

impl From<Fields<'_>> for Body {
    fn from(fields: Fields<'_>) -> Self {
        Self(
            fields
                .unique()
                .map(|(k, v)| (Cow::Owned(k.to_owned()), v.to_owned_value()))
                .collect(),
        )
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
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(from = "Map<String, Json>")]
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

    /// Looks up a configured or automatic field as a borrowed value.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
    /// assert_eq!(source.get("service").unwrap().as_str(), Some("uploads"));
    /// ```
    pub fn get(&self, key: &str) -> Option<Value<'_>> {
        match key {
            "component" if self.component.is_some() => self.component.as_deref().map(Value::Str),
            "code_location" if self.location.is_some() => self.location.as_deref().map(Value::Str),
            _ => self.fields.get(key).map(Value::from),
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
        self.get(key)?.as_str()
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

    /// Yields all configured and automatic fields once each.
    ///
    /// ```rust
    /// # use monotelemetry_core::Source;
    /// let mut source = Source::default();
    /// source.insert("service".into(), "uploads".into());
    /// assert!(source.iter().any(|(key, _)| key == "service"));
    /// ```
    pub fn iter(&self) -> impl Iterator<Item = (&str, Value<'_>)> {
        self.fields
            .iter()
            .map(|(k, v)| (k.as_str(), v.into()))
            .chain(self.callsite().map(|(k, v)| (k, Value::Str(v))))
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
            && self.iter().all(|(k, v)| {
                if let Some(text) = v.as_str() {
                    return other.get_str(k) == Some(text);
                }
                self.fields.get(k) == other.fields.get(k)
            })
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

impl From<Fields<'_>> for Source {
    fn from(fields: Fields<'_>) -> Self {
        fields.to_map().into()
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
/// # use monotelemetry_core::{Event, Timestamp, Body, Source, Context};
/// let event = Event {
///     time: Timestamp::now(),
///     name: "file.uploaded".into(),
///     body: Body::default(),
///     source: Source::default(),
///     context: Context::new().with("file_id", "F42"),
/// };
/// assert_eq!(event.context.get("file_id"), Some("F42"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Event {
    /// When the event occurred.
    pub time: Timestamp,
    /// The kind of occurrence, shared by events of the same kind.
    pub name: Cow<'static, str>,
    /// Details specific to this occurrence.
    pub body: Body,
    /// Where the event was emitted.
    pub source: Source,
    /// Shared fields captured when the event was emitted.
    pub context: Context,
}

impl Event {
    /// Adds a context field without replacing an existing value, including an empty string.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Event, Timestamp, Body, Source, Context};
    /// # let mut event = Event {
    /// #     time: Timestamp::now(),
    /// #     name: "file.uploaded".into(),
    /// #     body: Body::default(),
    /// #     source: Source::default(),
    /// #     context: Context::new(),
    /// # };
    /// event.add_context("file_id", "F42");
    /// event.add_context("file_id", "F43");
    /// assert_eq!(event.context.get("file_id"), Some("F42"));
    /// ```
    pub fn add_context(&mut self, key: &str, value: impl std::fmt::Display) {
        if self.context.get(key).is_none() {
            self.context = std::mem::take(&mut self.context).with(key, value);
        }
    }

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
