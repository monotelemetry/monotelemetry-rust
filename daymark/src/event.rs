use std::collections::HashMap;
use std::fmt;
use std::ops::Deref;

use serde::Deserialize;
use serde::Serialize;
use serde::Serializer;
use serde::ser::SerializeMap as _;

use crate::Baggage;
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

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(untagged)]
pub enum EventName<'a> {
    Static(&'static str),
    Borrowed(&'a str),
}

impl<'a> EventName<'a> {
    pub fn as_str(self) -> &'a str {
        match self {
            Self::Borrowed(name) => name,
            Self::Static(name) => name,
        }
    }
}

impl<'a, T: AsRef<str> + ?Sized> From<&'a T> for EventName<'a> {
    fn from(name: &'a T) -> Self {
        Self::Borrowed(name.as_ref())
    }
}

impl Deref for EventName<'_> {
    type Target = str;

    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for EventName<'_> {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for EventName<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl<T: AsRef<str> + ?Sized> PartialEq<T> for EventName<'_> {
    fn eq(&self, other: &T) -> bool {
        self.as_str() == other.as_ref()
    }
}

impl Eq for EventName<'_> {}

#[derive(Clone, Copy, Serialize)]
pub struct Event<'a> {
    pub ts: Timestamp,
    pub name: EventName<'a>,
    pub resource: &'a Baggage,
    pub context: &'a Baggage,
    pub body: Fields<'a>,
}

impl Event<'_> {
    pub fn to_owned(&self) -> OwnedEvent {
        let mut body = serde_json::Map::new();
        for (key, value) in self.body.unique() {
            body.insert(key.to_owned(), value.to_owned_value());
        }
        OwnedEvent {
            ts: self.ts,
            name: self.name.as_str().to_owned(),
            resource: self.resource.clone(),
            context: self.context.clone(),
            body,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnedEvent {
    pub ts: Timestamp,
    pub name: String,
    pub resource: Baggage,
    pub context: Baggage,
    pub body: serde_json::Map<String, serde_json::Value>,
}
