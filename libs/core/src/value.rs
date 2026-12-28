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
use std::fmt;
use std::sync::Arc;

use crate::Fields;

/// A field value that can borrow data until the event is recorded. Use
/// [`to_owned_value`](Self::to_owned_value) to keep a JSON copy.
///
/// ```rust
/// # use monotelemetry_core::Value;
/// let size = Value::from(4096_u64);
/// assert_eq!(size.as_u64(), Some(4096));
/// ```
#[derive(Clone, Copy)]
pub enum Value<'a> {
    /// JSON null.
    Null,
    /// A boolean.
    Bool(bool),
    /// A signed integer.
    Int(i64),
    /// An unsigned integer.
    Uint(u64),
    /// A floating-point number. Non-finite values serialize as null.
    Float(f64),
    /// Borrowed text.
    Str(&'a str),
    /// Text produced by `format_args!`.
    Fmt(fmt::Arguments<'a>),
    /// Text rendered using `Display`.
    Display(&'a dyn fmt::Display),
    /// Text rendered using `Debug`.
    Debug(&'a dyn fmt::Debug),
    /// A borrowed sequence.
    Array(&'a [Value<'a>]),
    /// Borrowed key-value pairs.
    Object(&'a [(&'a str, Value<'a>)]),
    /// A borrowed value serialized on demand.
    Serde(&'a dyn erased_serde::Serialize),
}

/// Records a value as a string using `Display`.
///
/// ```rust
/// # use monotelemetry_core::display;
/// assert_eq!(display(&42).to_owned_value(), "42");
/// ```
pub fn display<T: fmt::Display>(value: &T) -> Value<'_> {
    Value::Display(value)
}

/// Records a value as a string using `Debug`.
///
/// ```rust
/// # use monotelemetry_core::debug;
/// assert_eq!(debug(&Some(42)).to_owned_value(), "Some(42)");
/// ```
pub fn debug<T: fmt::Debug>(value: &T) -> Value<'_> {
    Value::Debug(value)
}

impl<'a> Value<'a> {
    /// Borrows a serializable value and defers serialization until capture.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// let ids = vec![1, 2];
    /// assert_eq!(Value::serde(&ids).to_owned_value()[0], 1);
    /// ```
    #[inline]
    pub fn serde<T: serde::Serialize>(value: &'a T) -> Self {
        Self::Serde(value)
    }

    /// Recognizes null and non-finite floating-point numbers.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// assert!(Value::Float(f64::NAN).is_null());
    /// ```
    #[inline]
    pub const fn is_null(&self) -> bool {
        matches!(*self, Self::Null) || matches!(*self, Self::Float(f) if !f.is_finite())
    }

    /// Returns a boolean without parsing strings.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// assert_eq!(Value::Bool(true).as_bool(), Some(true));
    /// ```
    #[inline]
    pub const fn as_bool(&self) -> Option<bool> {
        match *self {
            Self::Bool(b) => Some(b),
            _ => None,
        }
    }

    /// Returns an integer if it fits in `i64`.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// assert_eq!(Value::Uint(u64::MAX).as_i64(), None);
    /// ```
    #[inline]
    pub fn as_i64(&self) -> Option<i64> {
        match *self {
            Self::Int(i) => Some(i),
            Self::Uint(u) => i64::try_from(u).ok(),
            _ => None,
        }
    }

    /// Returns a nonnegative integer as `u64`.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// assert_eq!(Value::Int(-1).as_u64(), None);
    /// ```
    #[inline]
    pub fn as_u64(&self) -> Option<u64> {
        match *self {
            Self::Uint(u) => Some(u),
            Self::Int(i) => u64::try_from(i).ok(),
            _ => None,
        }
    }

    /// Returns a finite number as `f64`. Large integers can lose precision.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// assert_eq!(Value::Uint(42).as_f64(), Some(42.0));
    /// ```
    #[inline]
    pub const fn as_f64(&self) -> Option<f64> {
        match *self {
            Self::Float(f) if f.is_finite() => Some(f),
            Self::Int(i) => Some(i as f64),
            Self::Uint(u) => Some(u as f64),
            _ => None,
        }
    }

    /// Borrows text when available without formatting.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// assert_eq!(Value::Str("pdf").as_str(), Some("pdf"));
    /// ```
    #[inline]
    pub fn as_str(&self) -> Option<&'a str> {
        match *self {
            Self::Str(s) => Some(s),
            Self::Fmt(args) => args.as_str(),
            _ => None,
        }
    }

    /// Borrows the elements of an explicit `Array`. Deferred Serde values are left untouched.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// let tags = Value::Array(&[Value::Str("pdf")]);
    /// assert_eq!(tags.as_array().unwrap()[0].as_str(), Some("pdf"));
    /// ```
    #[inline]
    pub const fn as_array(&self) -> Option<&'a [Self]> {
        match *self {
            Self::Array(items) => Some(items),
            _ => None,
        }
    }

    /// Borrows the entries of an explicit `Object`.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// let file = Value::Object(&[("size", Value::Uint(42))]);
    /// assert_eq!(file.as_object().unwrap()[0].0, "size");
    /// ```
    #[inline]
    pub const fn as_object(&self) -> Option<&'a [(&'a str, Self)]> {
        match *self {
            Self::Object(entries) => Some(entries),
            _ => None,
        }
    }

    /// Looks up the last occurrence of a key in an explicit `Object`.
    ///
    /// ```rust
    /// # use monotelemetry_core::Value;
    /// let file = Value::Object(&[("size", Value::Uint(42))]);
    /// assert_eq!(file.get("size").unwrap().as_u64(), Some(42));
    /// ```
    #[inline]
    pub fn get(&self, key: &str) -> Option<Self> {
        Fields(self.as_object()?).get(key)
    }
}

pub trait DirectValue {
    fn direct(&self) -> Value<'_>;
}

macro_rules! scalar {
    ($($ty:ty => $convert:expr),+ $(,)?) => {$(
        impl From<$ty> for Value<'_> {
            #[inline]
            fn from(value: $ty) -> Self {
                ($convert)(value)
            }
        }

        impl DirectValue for $ty {
            #[inline]
            fn direct(&self) -> Value<'_> {
                (*self).into()
            }
        }
    )+};
}

scalar!(
    () => |()| Value::Null,
    bool => Value::Bool,
    i8 => |v: i8| Value::Int(v.into()),
    i16 => |v: i16| Value::Int(v.into()),
    i32 => |v: i32| Value::Int(v.into()),
    i64 => Value::Int,
    isize => |v: isize| Value::Int(v as i64),
    u8 => |v: u8| Value::Uint(v.into()),
    u16 => |v: u16| Value::Uint(v.into()),
    u32 => |v: u32| Value::Uint(v.into()),
    u64 => Value::Uint,
    usize => |v: usize| Value::Uint(v as u64),
    f32 => |v: f32| Value::from(f64::from(v)),
    f64 => |v: f64| if v.is_finite() { Value::Float(v) } else {Value::Null},
);

impl<'a> From<&'a str> for Value<'a> {
    #[inline]
    fn from(v: &'a str) -> Self {
        Self::Str(v)
    }
}

impl<'a> From<&'a String> for Value<'a> {
    #[inline]
    fn from(v: &'a String) -> Self {
        Self::Str(v.as_str())
    }
}

impl<'a> From<fmt::Arguments<'a>> for Value<'a> {
    #[inline]
    fn from(v: fmt::Arguments<'a>) -> Self {
        Self::Fmt(v)
    }
}

impl<'a> From<&'a [Value<'a>]> for Value<'a> {
    #[inline]
    fn from(v: &'a [Value<'a>]) -> Self {
        Self::Array(v)
    }
}

impl<'a> From<&'a [(&'a str, Value<'a>)]> for Value<'a> {
    #[inline]
    fn from(v: &'a [(&'a str, Value<'a>)]) -> Self {
        Self::Object(v)
    }
}

impl<'a, T: Into<Value<'a>>> From<Option<T>> for Value<'a> {
    #[inline]
    fn from(v: Option<T>) -> Self {
        v.map_or(Self::Null, Into::into)
    }
}

#[doc(hidden)]
pub struct Wrap<'a, T: ?Sized>(pub &'a T);

macro_rules! impl_direct_as_str {
    ($($t:ty),+ $(,)?) => {$(
        impl DirectValue for $t {
            #[inline] fn direct(&self) -> Value<'_> { Value::Str(self.as_ref()) }
        }
    )+};
}

impl_direct_as_str!(str, String, Cow<'_, str>, Box<str>, Arc<str>);

impl DirectValue for serde_json::Value {
    fn direct(&self) -> Value<'_> {
        match self {
            Self::Null => Value::Null,
            Self::Bool(b) => Value::Bool(*b),
            Self::Number(n) => {
                if let Some(u) = n.as_u64() {
                    return Value::Uint(u);
                }
                if let Some(i) = n.as_i64() {
                    return Value::Int(i);
                }
                Value::from(n.as_f64())
            }
            Self::String(s) => Value::Str(s),
            Self::Array(_) | Self::Object(_) => Value::Serde(self),
        }
    }
}

impl<'a> From<&'a serde_json::Value> for Value<'a> {
    fn from(value: &'a serde_json::Value) -> Self {
        value.direct()
    }
}

impl DirectValue for fmt::Arguments<'_> {
    #[inline]
    fn direct(&self) -> Value<'_> {
        Value::Fmt(*self)
    }
}

impl DirectValue for Value<'_> {
    #[inline]
    fn direct(&self) -> Value<'_> {
        *self
    }
}

impl<T: DirectValue + ?Sized> DirectValue for &T {
    #[inline]
    fn direct(&self) -> Value<'_> {
        (**self).direct()
    }
}

impl<T: DirectValue + ?Sized> DirectValue for &mut T {
    #[inline]
    fn direct(&self) -> Value<'_> {
        (**self).direct()
    }
}

impl<T: DirectValue> DirectValue for Option<T> {
    #[inline]
    fn direct(&self) -> Value<'_> {
        self.as_ref().map_or(Value::Null, DirectValue::direct)
    }
}

#[doc(hidden)]
pub trait ToValue<'a> {
    fn to_value(self) -> Value<'a>;
}

impl<'a, T: DirectValue + ?Sized> ToValue<'a> for &&Wrap<'a, T> {
    #[inline]
    fn to_value(self) -> Value<'a> {
        self.0.direct()
    }
}

impl<'a, T: serde::Serialize> ToValue<'a> for &Wrap<'a, T> {
    #[inline]
    fn to_value(self) -> Value<'a> {
        Value::Serde(self.0)
    }
}
