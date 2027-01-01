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

#![cfg_attr(docsrs, feature(doc_cfg))]
#![deny(missing_docs)]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

use std::borrow::Cow;
use std::fmt;
use std::ops::Index;

use serde::Serialize;
use smol_str::SmolStr;

mod collections;
pub use self::collections::Array;
pub use self::collections::Object;

mod number;
pub use self::number::Number;

#[cfg(feature = "capture")]
mod ser;
#[cfg(feature = "capture")]
pub use self::ser::CaptureError;
#[cfg(feature = "capture")]
pub use self::ser::to_value;

/// An owned event field. Arrays and objects contain the same value type at every depth.
///
/// Indexing a missing key, an out-of-bounds element or a value of the wrong type
/// returns [`Value::Null`]. Use [`Value::get`] to distinguish a missing key
/// from an explicit null. Non-finite floats convert to null. Finite floats
/// retain their type even when they represent whole numbers.
///
/// ```rust
/// # use monotelemetry_value::Value;
/// let file: Value = [("checksum", Value::Null)].into_iter().collect();
/// assert_eq!(file.get("checksum"), Some(&Value::Null));
/// assert_eq!(file.get("missing"), None);
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum Value {
    /// An explicit JSON null.
    #[default]
    Null,
    /// A boolean.
    Bool(bool),
    /// An integer or finite floating-point number.
    Number(Number),
    /// An owned or static string.
    String(Text),
    /// An ordered sequence of values.
    Array(Array),
    /// A collection of named values.
    Object(Object),
}

impl Value {
    /// Keeps a static string without allocating.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// let method = Value::from_static("GET");
    /// assert_eq!(method.as_str(), Some("GET"));
    /// ```
    pub const fn from_static(text: &'static str) -> Self {
        Self::String(Text::from_static(text))
    }

    /// Borrows the text of a string.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// assert_eq!(Value::from("GET").as_str(), Some("GET"));
    /// ```
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(value) => Some(value.as_str()),
            _ => None,
        }
    }

    /// Reads a boolean.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// assert_eq!(Value::from(true).as_bool(), Some(true));
    /// ```
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }

    /// Reads an integer in the signed 64-bit range.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// assert_eq!(Value::from(-1).as_i64(), Some(-1));
    /// ```
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Number(value) => value.as_i64(),
            _ => None,
        }
    }

    /// Reads a nonnegative integer.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// assert_eq!(Value::from(u64::MAX).as_u64(), Some(u64::MAX));
    /// ```
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Number(value) => value.as_u64(),
            _ => None,
        }
    }

    /// Reads a number as a float. Large integers can lose precision.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// assert_eq!(Value::from(0.25).as_f64(), Some(0.25));
    /// ```
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Number(value) => Some(value.as_f64()),
            _ => None,
        }
    }

    /// Borrows the elements of an array.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// let ids = Value::from(vec![Value::from(3)]);
    /// assert_eq!(ids.as_array().unwrap()[0], 3);
    /// ```
    pub fn as_array(&self) -> Option<&Array> {
        match self {
            Self::Array(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows the elements of an array for editing.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// let mut ids = Value::from(vec![Value::from(3)]);
    /// ids.as_array_mut().unwrap()[0] = 4.into();
    /// assert_eq!(ids[0], 4);
    /// ```
    pub fn as_array_mut(&mut self) -> Option<&mut Array> {
        match self {
            Self::Array(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows an object.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// let data: Value = [("id", 3.into())].into_iter().collect();
    /// assert_eq!(data.as_object().unwrap().len(), 1);
    /// ```
    pub fn as_object(&self) -> Option<&Object> {
        match self {
            Self::Object(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows an object for editing.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// let mut data: Value = [("token", "secret".into())].into_iter().collect();
    /// for (_, v) in data.as_object_mut().unwrap().iter_mut() {
    ///     *v = Value::Null;
    /// }
    /// assert_eq!(data["token"], Value::Null);
    /// ```
    pub fn as_object_mut(&mut self) -> Option<&mut Object> {
        match self {
            Self::Object(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows a named object field.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// let data: Value = [("id", 3.into())].into_iter().collect();
    /// assert_eq!(data.get("id").unwrap(), 3);
    /// ```
    pub fn get(&self, key: &str) -> Option<&Self> {
        self.as_object()?.get(key)
    }

    /// Edits an existing object field without creating a missing key.
    ///
    /// ```rust
    /// # use monotelemetry_value::Value;
    /// let mut data: Value = [("id", 3.into())].into_iter().collect();
    /// *data.get_mut("id").unwrap() = 4.into();
    /// assert_eq!(data["id"], 4);
    /// ```
    pub fn get_mut(&mut self, key: &str) -> Option<&mut Self> {
        self.as_object_mut()?.get_mut(key)
    }
}

impl Index<&str> for Value {
    type Output = Value;

    fn index(&self, key: &str) -> &Value {
        self.get(key).unwrap_or(&Value::Null)
    }
}

impl Index<usize> for Value {
    type Output = Value;

    fn index(&self, index: usize) -> &Value {
        self.as_array()
            .and_then(|items| items.get(index))
            .unwrap_or(&Value::Null)
    }
}

impl From<Vec<Value>> for Value {
    fn from(items: Vec<Value>) -> Self {
        Self::Array(items.into())
    }
}

impl<K: Into<Cow<'static, str>>> FromIterator<(K, Value)> for Value {
    fn from_iter<I: IntoIterator<Item = (K, Value)>>(iter: I) -> Self {
        Self::Object(iter.into_iter().collect())
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Self::String(s.into())
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Self::String(s.into())
    }
}

impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Self::Bool(b)
    }
}

impl From<f64> for Value {
    fn from(n: f64) -> Self {
        match Number::from_f64(n) {
            Some(n) => Self::Number(n),
            None => Self::Null,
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

macro_rules! integers {
    ($($t:ty),*) => {$(
        impl From<$t> for Value {
            fn from(n: $t) -> Self {
                Self::Number(n.into())
            }
        }
    )*};
}

integers!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize);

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

/// String contents of a [`Value::String`].
///
/// ```rust
/// # use monotelemetry_value::{Text, Value};
/// let method = Value::String(Text::from("GET"));
/// assert_eq!(method.as_str(), Some("GET"));
/// ```
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct Text(SmolStr);

impl Text {
    const fn from_static(text: &'static str) -> Self {
        Self(SmolStr::new_static(text))
    }

    /// Borrows the string without copying it.
    ///
    /// ```rust
    /// # use monotelemetry_value::Text;
    /// let text = Text::from("GET");
    /// assert_eq!(text.as_str(), "GET");
    /// ```
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl AsRef<str> for Text {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for Text {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<&str> for Text {
    fn from(s: &str) -> Self {
        Self(SmolStr::new(s))
    }
}

impl From<String> for Text {
    fn from(s: String) -> Self {
        Self(SmolStr::new(s))
    }
}
