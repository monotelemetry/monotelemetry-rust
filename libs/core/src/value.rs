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

use std::ops::Index;

use serde::Serialize;
use serde::Serializer;
use smol_str::SmolStr;

/// An owned event field. Arrays and objects contain the same value type at every depth.
#[derive(Clone, Debug, PartialEq, Serialize, Default)]
#[serde(transparent)]
pub struct Value(Repr);

impl Eq for Value {}

#[derive(Clone, Debug, PartialEq, Serialize, Default)]
#[serde(untagged)]
enum Repr {
    #[default]
    Null,
    Bool(bool),
    Negative(i64),
    Unsigned(u64),
    Float(f64),
    String(SmolStr),
    Array(Box<[Value]>),
    Object(#[serde(serialize_with = "serialize_object")] Box<[(SmolStr, Value)]>),
}

fn serialize_object<S: Serializer>(
    fields: &[(SmolStr, Value)],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_map(fields.iter().map(|(key, value)| (key, value)))
}

impl Value {
    /// JSON null, distinct from a missing field.
    pub const NULL: Self = Self(Repr::Null);

    /// Keeps a static string without allocating.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// let method = Value::from_static("GET");
    /// assert_eq!(method.as_str(), Some("GET"));
    /// ```
    pub const fn from_static(text: &'static str) -> Self {
        Self(Repr::String(SmolStr::new_static(text)))
    }

    /// Borrows the text of a string.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// assert_eq!(Value::from("GET").as_str(), Some("GET"));
    /// ```
    pub fn as_str(&self) -> Option<&str> {
        match &self.0 {
            Repr::String(text) => Some(text),
            _ => None,
        }
    }

    /// Reads a boolean.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// assert_eq!(Value::from(true).as_bool(), Some(true));
    /// ```
    pub fn as_bool(&self) -> Option<bool> {
        match self.0 {
            Repr::Bool(value) => Some(value),
            _ => None,
        }
    }

    /// Reads an integer in the signed 64-bit range.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// assert_eq!(Value::from(-1).as_i64(), Some(-1));
    /// ```
    pub fn as_i64(&self) -> Option<i64> {
        match self.0 {
            Repr::Negative(n) => Some(n),
            Repr::Unsigned(n) => i64::try_from(n).ok(),
            _ => None,
        }
    }

    /// Reads a nonnegative integer.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// assert_eq!(Value::from(u64::MAX).as_u64(), Some(u64::MAX));
    /// ```
    pub fn as_u64(&self) -> Option<u64> {
        match self.0 {
            Repr::Unsigned(n) => Some(n),
            _ => None,
        }
    }

    /// Reads a number as a float. Large integers can lose precision.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// assert_eq!(Value::from(0.25).as_f64(), Some(0.25));
    /// ```
    pub fn as_f64(&self) -> Option<f64> {
        match self.0 {
            Repr::Negative(n) => Some(n as f64),
            Repr::Unsigned(n) => Some(n as f64),
            Repr::Float(n) => Some(n),
            _ => None,
        }
    }

    /// Borrows the elements of an array.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// let ids = Value::from(vec![Value::from(3)]);
    /// assert_eq!(ids.as_array().unwrap()[0], 3);
    /// ```
    pub fn as_array(&self) -> Option<&[Self]> {
        match &self.0 {
            Repr::Array(items) => Some(items),
            _ => None,
        }
    }

    /// Borrows the elements of an array for editing.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// let mut ids = Value::from(vec![Value::from(3)]);
    /// ids.as_array_mut().unwrap()[0] = 4.into();
    /// assert_eq!(ids[0], 4);
    /// ```
    pub fn as_array_mut(&mut self) -> Option<&mut [Self]> {
        match &mut self.0 {
            Repr::Array(items) => Some(items),
            _ => None,
        }
    }

    /// Iterates over the fields of an object.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// let data: Value = [("id", 3.into())].into_iter().collect();
    /// assert_eq!(data.as_object().unwrap().len(), 1);
    /// ```
    pub fn as_object(&self) -> Option<impl ExactSizeIterator<Item = (&str, &Self)>> {
        match &self.0 {
            Repr::Object(fields) => Some(fields.iter().map(|(k, v)| (k.as_str(), v))),
            _ => None,
        }
    }

    /// Iterates over the fields of an object for editing.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// let mut data: Value = [("token", "secret".into())].into_iter().collect();
    /// for (_, v) in data.as_object_mut().unwrap() {
    ///     *v = Value::NULL;
    /// }
    /// assert_eq!(data["token"], Value::NULL);
    /// ```
    pub fn as_object_mut(&mut self) -> Option<impl ExactSizeIterator<Item = (&str, &mut Self)>> {
        match &mut self.0 {
            Repr::Object(fields) => Some(fields.iter_mut().map(|(k, v)| (k.as_str(), v))),
            _ => None,
        }
    }

    /// Borrows a named object field.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// let data: Value = [("id", 3.into())].into_iter().collect();
    /// assert_eq!(data.get("id").unwrap(), 3);
    /// ```
    pub fn get(&self, key: &str) -> Option<&Self> {
        let Repr::Object(fields) = &self.0 else {
            return None;
        };
        let i = fields.binary_search_by(|(k, _)| k.as_str().cmp(key)).ok()?;
        Some(&fields[i].1)
    }

    /// Edits an existing object field without creating a missing key.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// let mut data: Value = [("id", 3.into())].into_iter().collect();
    /// *data.get_mut("id").unwrap() = 4.into();
    /// assert_eq!(data["id"], 4);
    /// ```
    pub fn get_mut(&mut self, key: &str) -> Option<&mut Self> {
        let Repr::Object(fields) = &mut self.0 else {
            return None;
        };
        let i = fields.binary_search_by(|(k, _)| k.as_str().cmp(key)).ok()?;
        Some(&mut fields[i].1)
    }
}

impl Index<&str> for Value {
    type Output = Self;

    fn index(&self, key: &str) -> &Self {
        self.get(key).unwrap_or(&Self::NULL)
    }
}

impl Index<usize> for Value {
    type Output = Self;

    fn index(&self, index: usize) -> &Self {
        self.as_array()
            .and_then(|items| items.get(index))
            .unwrap_or(&Self::NULL)
    }
}

impl From<Vec<Value>> for Value {
    fn from(items: Vec<Value>) -> Self {
        Self(Repr::Array(items.into_boxed_slice()))
    }
}

impl<K: AsRef<str>> FromIterator<(K, Value)> for Value {
    fn from_iter<T: IntoIterator<Item = (K, Value)>>(iter: T) -> Self {
        let mut fields: Vec<_> = iter
            .into_iter()
            .map(|(k, v)| (SmolStr::new(k), v))
            .collect();
        fields.sort_by(|a, b| a.0.cmp(&b.0));
        fields.dedup_by(|later, earlier| {
            if later.0 != earlier.0 {
                return false;
            }
            std::mem::swap(later, earlier);
            true
        });
        Self(Repr::Object(fields.into_boxed_slice()))
    }
}

impl From<&str> for Value {
    fn from(text: &str) -> Self {
        Self(Repr::String(SmolStr::new(text)))
    }
}

impl From<String> for Value {
    fn from(text: String) -> Self {
        Self::from(text.as_str())
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self(Repr::Bool(value))
    }
}

impl From<f64> for Value {
    fn from(n: f64) -> Self {
        if n.is_finite() {
            Self(Repr::Float(n))
        } else {
            Self::NULL
        }
    }
}

impl From<f32> for Value {
    fn from(n: f32) -> Self {
        Self::from(f64::from(n))
    }
}

impl PartialEq<str> for Value {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == Some(other)
    }
}

impl PartialEq<&str> for Value {
    fn eq(&self, other: &&str) -> bool {
        self == *other
    }
}

impl PartialEq<String> for Value {
    fn eq(&self, other: &String) -> bool {
        self == other.as_str()
    }
}

impl From<i64> for Value {
    fn from(n: i64) -> Self {
        if n < 0 {
            Self(Repr::Negative(n))
        } else {
            Self(Repr::Unsigned(n as u64))
        }
    }
}

impl From<u64> for Value {
    fn from(n: u64) -> Self {
        Self(Repr::Unsigned(n))
    }
}

macro_rules! integers {
    ($wide:ty, $($t:ty),*) => {$(
        impl From<$t> for Value {
            fn from(n: $t) -> Self {
                Self::from(n as $wide)
            }
        }
    )*};
}

integers!(i64, i8, i16, i32, isize);
integers!(u64, u8, u16, u32, usize);

macro_rules! compare {
    ($getter:ident, $($t:ty),*) => {$(
        impl PartialEq<$t> for Value {
            fn eq(&self, other: &$t) -> bool {
                self.$getter() == Some(*other as _)
            }
        }

        impl PartialEq<$t> for &Value {
            fn eq(&self, other: &$t) -> bool {
                **self == *other
            }
        }
    )*};
}

compare!(as_bool, bool);
compare!(as_i64, i8, i16, i32, i64, isize);
compare!(as_u64, u8, u16, u32, u64, usize);
compare!(as_f64, f32, f64);
