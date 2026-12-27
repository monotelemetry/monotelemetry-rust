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

#[derive(Clone, Copy, Default)]
pub struct Fields<'a>(pub &'a [(&'a str, Value<'a>)]);

impl<'a> Fields<'a> {
    pub fn get(self, key: &str) -> Option<Value<'a>> {
        self.0
            .iter()
            .rev()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| *v)
    }

    pub fn iter(self) -> impl ExactSizeIterator<Item = (&'a str, Value<'a>)> {
        self.0.iter().copied()
    }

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

    pub fn len(self) -> usize {
        self.0.len()
    }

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

    pub fn get(&self, key: &str) -> Option<&Json> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    pub fn get_mut(&mut self, key: &str) -> Option<&mut Json> {
        self.0.iter_mut().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    pub fn insert(&mut self, key: Cow<'static, str>, value: Json) -> Option<Json> {
        if let Some(old) = self.get_mut(&key) {
            return Some(std::mem::replace(old, value));
        }
        self.0.push((key, value));
        None
    }

    pub fn remove(&mut self, key: &str) -> Option<Json> {
        let i = self.0.iter().position(|(k, _)| k == key)?;
        Some(self.0.remove(i).1)
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &Json)> {
        self.0.iter().map(|(k, v)| (k.as_ref(), v))
    }

    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut Json> {
        self.0.iter_mut().map(|(_, v)| v)
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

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

    pub fn get(&self, key: &str) -> Option<Value<'_>> {
        match key {
            "component" if self.component.is_some() => self.component.as_deref().map(Value::Str),
            "code_location" if self.location.is_some() => self.location.as_deref().map(Value::Str),
            _ => self.fields.get(key).map(Value::from),
        }
    }

    pub fn get_str(&self, key: &str) -> Option<&str> {
        self.get(key)?.as_str()
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    pub fn callsite(&self) -> impl Iterator<Item = (&'static str, &Cow<'static, str>)> {
        self.component
            .as_ref()
            .map(|v| ("component", v))
            .into_iter()
            .chain(self.location.as_ref().map(|v| ("code_location", v)))
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, Value<'_>)> {
        self.fields
            .iter()
            .map(|(k, v)| (k.as_str(), v.into()))
            .chain(self.callsite().map(|(k, v)| (k, Value::Str(v))))
    }

    pub fn len(&self) -> usize {
        self.fields.len()
            + usize::from(self.component.is_some())
            + usize::from(self.location.is_some())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn insert(&mut self, key: String, value: Json) -> Option<Json> {
        let old = self.remove(&key);
        Arc::make_mut(&mut self.fields).insert(key, value);
        old
    }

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

    pub fn configured_fields(&self) -> &Map<String, Json> {
        &self.fields
    }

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Event {
    pub time: Timestamp,
    pub name: &'static str,
    pub body: Body,
    pub source: Source,
    pub context: Context,
}

impl Event {
    /// Adds a context field without replacing an existing value, including an empty string.
    pub fn add_context(&mut self, key: &str, value: impl std::fmt::Display) {
        if self.context.get(key).is_none() {
            self.context = std::mem::take(&mut self.context).with(key, value);
        }
    }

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
