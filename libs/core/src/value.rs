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
use std::ops::Deref;

use serde::Serialize;
use serde_json::Map;
use serde_json::Number;
use serde_json::Value as Json;

/// A borrowed event field, including elements of nested arrays and objects.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum ValueRef<'a> {
    /// An explicit null, distinct from a missing field.
    Null,
    /// A boolean.
    Bool(bool),
    /// A number in its original precision.
    Number(NumberRef<'a>),
    /// Text from a field or call site.
    Str(StrRef<'a>),
    /// An ordered sequence of values.
    Array(ArrayRef<'a>),
    /// A collection of named values.
    Object(ObjectRef<'a>),
}

impl<'a> ValueRef<'a> {
    #[expect(
        clippy::ptr_arg,
        reason = "preserve the static lifetime of borrowed call-site text"
    )]
    pub(crate) fn origin(value: &'a Cow<'static, str>) -> Self {
        match value {
            Cow::Borrowed(s) => Self::Str(StrRef(Text::Static(s))),
            Cow::Owned(s) => Self::from(s.as_str()),
        }
    }

    /// Borrows the contents of a string field.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// assert_eq!(ValueRef::from("orders").as_str(), Some("orders"));
    /// ```
    pub fn as_str(self) -> Option<&'a str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Returns a boolean for a boolean field.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// assert_eq!(ValueRef::Bool(true).as_bool(), Some(true));
    /// ```
    pub fn as_bool(self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(b),
            _ => None,
        }
    }

    /// Reads the field as a signed 64-bit integer when possible.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// let n = serde_json::json!(-3);
    /// assert_eq!(ValueRef::from(&n).as_i64(), Some(-3));
    /// ```
    pub fn as_i64(self) -> Option<i64> {
        match self {
            Self::Number(n) => n.as_i64(),
            _ => None,
        }
    }

    /// Reads the field as an unsigned 64-bit integer when possible.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// let n = serde_json::json!(42);
    /// assert_eq!(ValueRef::from(&n).as_u64(), Some(42));
    /// ```
    pub fn as_u64(self) -> Option<u64> {
        match self {
            Self::Number(n) => n.as_u64(),
            _ => None,
        }
    }

    /// Reads the field as a floating-point number when possible.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// let n = serde_json::json!(0.5);
    /// assert_eq!(ValueRef::from(&n).as_f64(), Some(0.5));
    /// ```
    pub fn as_f64(self) -> Option<f64> {
        match self {
            Self::Number(n) => n.as_f64(),
            _ => None,
        }
    }
}

impl<'a> From<&'a str> for ValueRef<'a> {
    fn from(text: &'a str) -> Self {
        Self::Str(StrRef(Text::Borrowed(text)))
    }
}

impl<'a> From<&'a Json> for ValueRef<'a> {
    fn from(value: &'a Json) -> Self {
        match value {
            Json::Null => Self::Null,
            Json::Bool(b) => Self::Bool(*b),
            Json::Number(n) => Self::Number(NumberRef(n)),
            Json::String(s) => Self::from(s.as_str()),
            Json::Array(a) => Self::Array(ArrayRef(a)),
            Json::Object(o) => Self::Object(ObjectRef(o)),
        }
    }
}

impl PartialEq<&str> for ValueRef<'_> {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == Some(*other)
    }
}

impl From<ValueRef<'_>> for Json {
    fn from(value: ValueRef<'_>) -> Self {
        match value {
            ValueRef::Null => Json::Null,
            ValueRef::Bool(b) => Json::Bool(b),
            ValueRef::Number(n) => Json::Number(n.0.clone()),
            ValueRef::Str(s) => Json::String(s.as_str().to_owned()),
            ValueRef::Array(a) => Json::Array(a.0.to_vec()),
            ValueRef::Object(o) => Json::Object(o.0.clone()),
        }
    }
}

/// Borrowed text. Converting to `Cow<'static, str>` reuses static text and copies other text.
#[derive(Clone, Copy, Serialize)]
#[serde(transparent)]
pub struct StrRef<'a>(Text<'a>);

#[derive(Clone, Copy, Serialize)]
#[serde(untagged)]
enum Text<'a> {
    Static(&'static str),
    Borrowed(&'a str),
}

impl<'a> StrRef<'a> {
    /// Returns the text for the lifetime of the event.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// if let ValueRef::Str(text) = ValueRef::from("orders") {
    ///     assert_eq!(text.as_str(), "orders");
    /// }
    /// ```
    pub fn as_str(self) -> &'a str {
        match self.0 {
            Text::Static(s) | Text::Borrowed(s) => s,
        }
    }
}

impl Deref for StrRef<'_> {
    type Target = str;
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl From<StrRef<'_>> for Cow<'static, str> {
    fn from(value: StrRef<'_>) -> Self {
        match value.0 {
            Text::Static(s) => Cow::Borrowed(s),
            Text::Borrowed(s) => Cow::Owned(s.to_owned()),
        }
    }
}

impl std::fmt::Debug for StrRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.as_str().fmt(f)
    }
}

impl PartialEq for StrRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for StrRef<'_> {}

/// A borrowed number, retaining the original integer or floating-point representation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct NumberRef<'a>(&'a Number);

impl NumberRef<'_> {
    /// Reads the number as a signed 64-bit integer when possible.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// if let ValueRef::Number(n) = ValueRef::from(&serde_json::json!(-3)) {
    ///     assert_eq!(n.as_i64(), Some(-3));
    /// }
    /// ```
    pub fn as_i64(self) -> Option<i64> {
        self.0.as_i64()
    }

    /// Reads the number as an unsigned 64-bit integer when possible.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// if let ValueRef::Number(n) = ValueRef::from(&serde_json::json!(42)) {
    ///     assert_eq!(n.as_u64(), Some(42));
    /// }
    /// ```
    pub fn as_u64(self) -> Option<u64> {
        self.0.as_u64()
    }

    /// Reads the number as a floating-point number when possible.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// if let ValueRef::Number(n) = ValueRef::from(&serde_json::json!(0.5)) {
    ///     assert_eq!(n.as_f64(), Some(0.5));
    /// }
    /// ```
    pub fn as_f64(self) -> Option<f64> {
        self.0.as_f64()
    }
}

/// A borrowed sequence of event values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ArrayRef<'a>(&'a [Json]);

impl<'a> ArrayRef<'a> {
    /// Looks up a zero-based array element.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// if let ValueRef::Array(items) = ValueRef::from(&serde_json::json!(["a"])) {
    ///     assert_eq!(items.get(0).unwrap(), "a");
    /// }
    /// ```
    pub fn get(self, index: usize) -> Option<ValueRef<'a>> {
        self.0.get(index).map(ValueRef::from)
    }

    /// Yields array elements in order.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// if let ValueRef::Array(items) = ValueRef::from(&serde_json::json!(["a", "b"])) {
    ///     assert_eq!(items.iter().len(), 2);
    /// }
    /// ```
    pub fn iter(self) -> impl ExactSizeIterator<Item = ValueRef<'a>> {
        self.0.iter().map(ValueRef::from)
    }
}

/// A borrowed collection of named event values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ObjectRef<'a>(&'a Map<String, Json>);

impl<'a> ObjectRef<'a> {
    /// Looks up an object member by key.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// if let ValueRef::Object(fields) = ValueRef::from(&serde_json::json!({"id":"F42"})) {
    ///     assert_eq!(fields.get("id").unwrap(), "F42");
    /// }
    /// ```
    pub fn get(self, key: &str) -> Option<ValueRef<'a>> {
        self.0.get(key).map(ValueRef::from)
    }

    /// Yields each key and value.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueRef;
    /// if let ValueRef::Object(fields) = ValueRef::from(&serde_json::json!({"id":"F42"})) {
    ///     assert_eq!(fields.iter().next().unwrap().0, "id");
    /// }
    /// ```
    pub fn iter(self) -> impl ExactSizeIterator<Item = (&'a str, ValueRef<'a>)> {
        self.0
            .iter()
            .map(|(key, v)| (key.as_str(), ValueRef::from(v)))
    }
}
