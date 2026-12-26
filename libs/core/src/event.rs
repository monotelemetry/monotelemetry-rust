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

use serde::Deserialize;
use serde::Serialize;
use serde::Serializer;
use serde::ser::SerializeMap as _;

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

#[derive(Clone, Serialize)]
pub struct Event<'a> {
    pub time: Timestamp,
    pub name: Cow<'static, str>,
    pub body: Fields<'a>,
    pub source: Fields<'a>,
    pub context: &'a Context,
}

impl Event<'_> {
    pub fn to_owned(&self) -> OwnedEvent {
        OwnedEvent {
            time: self.time,
            name: self.name.to_string(),
            body: self.body.to_map(),
            source: self.source.to_map(),
            context: self.context.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnedEvent {
    pub time: Timestamp,
    pub name: String,
    pub body: serde_json::Map<String, serde_json::Value>,
    pub source: serde_json::Map<String, serde_json::Value>,
    pub context: Context,
}
