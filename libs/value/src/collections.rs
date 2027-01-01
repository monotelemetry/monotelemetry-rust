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
use std::mem;
use std::ops::Deref;
use std::ops::DerefMut;
use std::slice;

use serde::Serialize;
use serde::Serializer;

use crate::Value;

/// An ordered sequence. Build a batch with `collect` or `Vec::into` to avoid repeated resizing.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct Array(Box<[Value]>);

impl Array {
    /// Appends one element.
    ///
    /// ```rust
    /// # use monotelemetry_value::Array;
    /// let mut ids = Array::default();
    /// ids.push(42.into());
    /// assert_eq!(ids[0], 42);
    /// ```
    pub fn push(&mut self, value: Value) {
        self.insert(self.len(), value);
    }

    /// Inserts before `index`, shifting later elements to the right.
    /// Panics if `index` exceeds the length.
    ///
    /// ```rust
    /// # use monotelemetry_value::Array;
    /// let mut ids = Array::from(vec![3.into()]);
    /// ids.insert(0, 1.into());
    /// assert_eq!(ids[1], 3);
    /// ```
    pub fn insert(&mut self, index: usize, value: Value) {
        assert!(index <= self.len(), "array insertion index out of bounds");
        insert(&mut self.0, index, value);
    }

    /// Removes an element, returning `None` if the index is out of bounds.
    ///
    /// ```rust
    /// # use monotelemetry_value::Array;
    /// let mut ids = Array::from(vec![3.into()]);
    /// assert_eq!(ids.remove(0), Some(3.into()));
    /// assert_eq!(ids.remove(0), None);
    /// ```
    pub fn remove(&mut self, index: usize) -> Option<Value> {
        self.0.get(index)?;
        Some(remove(&mut self.0, index))
    }

    /// Keeps matching elements in their original order.
    ///
    /// ```rust
    /// # use monotelemetry_value::Array;
    /// let mut tags = Array::from(vec!["public".into(), "private".into()]);
    /// tags.retain(|tag| tag == "public");
    /// assert_eq!(tags.len(), 1);
    /// ```
    pub fn retain(&mut self, mut keep: impl FnMut(&Value) -> bool) {
        self.retain_mut(|value| keep(value));
    }

    /// Edits elements while deciding which ones to keep.
    ///
    /// ```rust
    /// # use monotelemetry_value::{Array, Value};
    /// let mut names = Array::from(vec!["Ada".into(), Value::Null]);
    /// names.retain_mut(|name| {
    ///     if name.as_str().is_none() {
    ///         return false;
    ///     }
    ///     *name = "redacted".into();
    ///     true
    /// });
    /// assert_eq!(names.len(), 1);
    /// assert_eq!(names[0], "redacted");
    /// ```
    pub fn retain_mut(&mut self, keep: impl FnMut(&mut Value) -> bool) {
        retain(&mut self.0, keep);
    }
}

impl Deref for Array {
    type Target = [Value];

    fn deref(&self) -> &[Value] {
        &self.0
    }
}

impl DerefMut for Array {
    fn deref_mut(&mut self) -> &mut [Value] {
        &mut self.0
    }
}

impl<'a> IntoIterator for &'a Array {
    type Item = &'a Value;
    type IntoIter = slice::Iter<'a, Value>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a> IntoIterator for &'a mut Array {
    type Item = &'a mut Value;
    type IntoIter = slice::IterMut<'a, Value>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter_mut()
    }
}

impl IntoIterator for Array {
    type Item = Value;
    type IntoIter = std::vec::IntoIter<Value>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_vec().into_iter()
    }
}

impl From<Vec<Value>> for Array {
    fn from(items: Vec<Value>) -> Self {
        Self(items.into_boxed_slice())
    }
}

impl FromIterator<Value> for Array {
    fn from_iter<I: IntoIterator<Item = Value>>(items: I) -> Self {
        Self(items.into_iter().collect())
    }
}

/// A JSON object with unique keys. Collecting duplicate keys keeps the last value.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Object(Box<[(Cow<'static, str>, Value)]>);

impl Serialize for Object {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
}

impl Object {
    pub(crate) fn from_fields(mut fields: Vec<(Cow<'static, str>, Value)>) -> Self {
        fields.sort_by(|a, b| a.0.cmp(&b.0));
        fields.dedup_by(|later, earlier| {
            if later.0 != earlier.0 {
                return false;
            }
            mem::swap(later, earlier);
            true
        });
        Self(fields.into_boxed_slice())
    }

    fn position(&self, key: &str) -> Result<usize, usize> {
        self.0.binary_search_by(|(k, _)| k.as_ref().cmp(key))
    }

    /// Borrows a field by name.
    ///
    /// ```rust
    /// # use monotelemetry_value::Object;
    /// let file: Object = [("id", 42.into())].into_iter().collect();
    /// assert_eq!(file.get("id"), Some(&42.into()));
    /// ```
    pub fn get(&self, key: &str) -> Option<&Value> {
        let index = self.position(key).ok()?;
        Some(&self.0[index].1)
    }

    /// Borrows an existing field for editing.
    ///
    /// ```rust
    /// # use monotelemetry_value::Object;
    /// let mut file: Object = [("name", "private".into())].into_iter().collect();
    /// *file.get_mut("name").unwrap() = "redacted".into();
    /// assert_eq!(file.get("name").unwrap(), "redacted");
    /// ```
    pub fn get_mut(&mut self, key: &str) -> Option<&mut Value> {
        let index = self.position(key).ok()?;
        Some(&mut self.0[index].1)
    }

    /// Checks whether a field is present, including explicit nulls.
    ///
    /// ```rust
    /// # use monotelemetry_value::{Object, Value};
    /// let file: Object = [("checksum", Value::Null)].into_iter().collect();
    /// assert!(file.contains_key("checksum"));
    /// ```
    pub fn contains_key(&self, key: &str) -> bool {
        self.position(key).is_ok()
    }

    /// Sets a field and returns the previous value, if any.
    ///
    /// ```rust
    /// # use monotelemetry_value::Object;
    /// let mut file = Object::default();
    /// assert_eq!(file.insert("pages", 3.into()), None);
    /// assert_eq!(file.insert("pages", 4.into()), Some(3.into()));
    /// ```
    pub fn insert(&mut self, key: impl Into<Cow<'static, str>>, value: Value) -> Option<Value> {
        let key = key.into();
        match self.position(&key) {
            Ok(index) => Some(mem::replace(&mut self.0[index].1, value)),
            Err(index) => {
                insert(&mut self.0, index, (key, value));
                None
            }
        }
    }

    /// Removes a field and returns its value, if present.
    ///
    /// ```rust
    /// # use monotelemetry_value::Object;
    /// let mut file: Object = [("token", "secret".into())].into_iter().collect();
    /// assert_eq!(file.remove("token"), Some("secret".into()));
    /// assert!(file.is_empty());
    /// ```
    pub fn remove(&mut self, key: &str) -> Option<Value> {
        let index = self.position(key).ok()?;
        Some(remove(&mut self.0, index).1)
    }

    /// Keeps matching fields and allows their values to be edited.
    ///
    /// ```rust
    /// # use monotelemetry_value::Object;
    /// let mut file: Object = [("id", 42.into()), ("token", "secret".into())]
    ///     .into_iter()
    ///     .collect();
    /// file.retain(|key, _| key == "id");
    /// assert!(!file.contains_key("token"));
    /// ```
    pub fn retain(&mut self, mut keep: impl FnMut(&str, &mut Value) -> bool) {
        retain(&mut self.0, |(key, value)| keep(key.as_ref(), value));
    }

    /// Borrows each field name and value.
    ///
    /// ```rust
    /// # use monotelemetry_value::Object;
    /// let file: Object = [("id", 42.into())].into_iter().collect();
    /// assert_eq!(file.iter().next().unwrap().0, "id");
    /// ```
    #[expect(
        clippy::implied_bounds_in_impls,
        reason = "rustdoc omits the item type on re-exports without an explicit Iterator bound"
    )]
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> + ExactSizeIterator {
        self.0.iter().map(|(key, value)| (key.as_ref(), value))
    }

    /// Borrows each field for editing while keeping its key fixed.
    ///
    /// ```rust
    /// # use monotelemetry_value::{Object, Value};
    /// let mut file: Object = [("name", "private".into())].into_iter().collect();
    /// for (_, value) in file.iter_mut() {
    ///     *value = Value::Null;
    /// }
    /// assert_eq!(file.get("name"), Some(&Value::Null));
    /// ```
    #[expect(
        clippy::implied_bounds_in_impls,
        reason = "rustdoc omits the item type on re-exports without an explicit Iterator bound"
    )]
    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&str, &mut Value)> + ExactSizeIterator {
        self.0.iter_mut().map(|(key, value)| (&**key, value))
    }

    /// Counts the distinct keys.
    ///
    /// ```rust
    /// # use monotelemetry_value::Object;
    /// let file: Object = [("id", 1.into()), ("id", 2.into())].into_iter().collect();
    /// assert_eq!(file.len(), 1);
    /// ```
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns whether there are no fields.
    ///
    /// ```rust
    /// # use monotelemetry_value::Object;
    /// assert!(Object::default().is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl IntoIterator for Object {
    type Item = (Cow<'static, str>, Value);
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_vec().into_iter()
    }
}

impl<K: Into<Cow<'static, str>>> FromIterator<(K, Value)> for Object {
    fn from_iter<I: IntoIterator<Item = (K, Value)>>(iter: I) -> Self {
        let fields = iter
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect();
        Self::from_fields(fields)
    }
}

fn insert<T>(slice: &mut Box<[T]>, index: usize, value: T) {
    let mut items = mem::take(slice).into_vec();
    items.reserve_exact(1);
    items.insert(index, value);
    *slice = items.into_boxed_slice();
}

fn remove<T>(slice: &mut Box<[T]>, index: usize) -> T {
    let mut items = mem::take(slice).into_vec();
    let removed = items.remove(index);
    *slice = items.into_boxed_slice();
    removed
}

fn retain<T>(slice: &mut Box<[T]>, keep: impl FnMut(&mut T) -> bool) {
    let mut items = mem::take(slice).into_vec();
    items.retain_mut(keep);
    *slice = items.into_boxed_slice();
}
