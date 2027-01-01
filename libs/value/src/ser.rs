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

use serde::Serialize;
use serde::Serializer;
use serde::ser::Error as _;
use serde::ser::SerializeMap;
use serde::ser::SerializeSeq;
use serde::ser::SerializeStruct;
use serde::ser::SerializeStructVariant;
use serde::ser::SerializeTuple;
use serde::ser::SerializeTupleStruct;
use serde::ser::SerializeTupleVariant;

use crate::Object;
use crate::Text;
use crate::Value;

/// A failure to capture a Serde input as an event value.
#[derive(Debug)]
pub struct CaptureError(String);

impl fmt::Display for CaptureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CaptureError {}

impl serde::ser::Error for CaptureError {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

/// Captures a Serde input as an owned event value. Returns an error for
/// unsupported map keys, out-of-range integers or a serialization failure.
///
/// ```rust
/// # use monotelemetry_value::to_value;
/// let methods = to_value(&["GET", "POST"]).unwrap();
/// assert_eq!(methods[1], "POST");
/// ```
pub fn to_value<T: Serialize + ?Sized>(value: &T) -> Result<Value, CaptureError> {
    value.serialize(Capture)
}

struct Capture;

const MAX_INITIAL_CAPACITY: usize = 4096;

macro_rules! scalar {
    ($($method:ident: $ty:ty),*) => {$(
        fn $method(self, value: $ty) -> Result<Value, CaptureError> {
            Ok(value.into())
        }
    )*};
}

impl Serializer for Capture {
    type Ok = Value;
    type Error = CaptureError;
    type SerializeSeq = Sequence;
    type SerializeTuple = Sequence;
    type SerializeTupleStruct = Sequence;
    type SerializeTupleVariant = Sequence;
    type SerializeMap = Map;
    type SerializeStruct = Map;
    type SerializeStructVariant = Map;

    scalar!(
        serialize_bool: bool,
        serialize_i8: i8, serialize_i16: i16, serialize_i32: i32, serialize_i64: i64,
        serialize_u8: u8, serialize_u16: u16, serialize_u32: u32, serialize_u64: u64,
        serialize_f32: f32, serialize_f64: f64, serialize_str: &str
    );

    fn serialize_i128(self, value: i128) -> Result<Value, CaptureError> {
        if value < 0 {
            return i64::try_from(value)
                .map(Value::from)
                .map_err(CaptureError::custom);
        }
        self.serialize_u128(value as u128)
    }

    fn serialize_u128(self, value: u128) -> Result<Value, CaptureError> {
        u64::try_from(value)
            .map(Value::from)
            .map_err(CaptureError::custom)
    }

    fn serialize_char(self, value: char) -> Result<Value, CaptureError> {
        self.serialize_str(value.encode_utf8(&mut [0; 4]))
    }

    fn serialize_bytes(self, bytes: &[u8]) -> Result<Value, CaptureError> {
        bytes.serialize(self)
    }

    fn serialize_none(self) -> Result<Value, CaptureError> {
        Ok(Value::Null)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Value, CaptureError> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<Value, CaptureError> {
        Ok(Value::Null)
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<Value, CaptureError> {
        Ok(Value::Null)
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<Value, CaptureError> {
        Ok(Value::String(Text::from_static(variant)))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<Value, CaptureError> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Value, CaptureError> {
        Ok(wrap(Some(variant), value.serialize(self)?))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Sequence, CaptureError> {
        Ok(Sequence {
            items: Vec::with_capacity(len.unwrap_or_default().min(MAX_INITIAL_CAPACITY)),
            variant: None,
        })
    }

    fn serialize_tuple(self, len: usize) -> Result<Sequence, CaptureError> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_struct(self, _: &'static str, len: usize) -> Result<Sequence, CaptureError> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Sequence, CaptureError> {
        let mut array = self.serialize_seq(Some(len))?;
        array.variant = Some(variant);
        Ok(array)
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Map, CaptureError> {
        Ok(Map {
            fields: Vec::with_capacity(len.unwrap_or_default().min(MAX_INITIAL_CAPACITY)),
            key: None,
            variant: None,
            raw: false,
        })
    }

    fn serialize_struct(self, name: &'static str, len: usize) -> Result<Map, CaptureError> {
        let mut object = self.serialize_map(Some(len))?;
        object.raw = matches!(
            name,
            "$serde_json::private::RawValue" | "$serde_json::private::Number"
        );
        Ok(object)
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Map, CaptureError> {
        let mut object = self.serialize_map(Some(len))?;
        object.variant = Some(variant);
        Ok(object)
    }
}

struct Sequence {
    items: Vec<Value>,
    variant: Option<&'static str>,
}

fn wrap(variant: Option<&'static str>, value: Value) -> Value {
    match variant {
        Some(name) => object(vec![(Cow::Borrowed(name), value)]),
        None => value,
    }
}

macro_rules! array {
    ($trait:ident, $method:ident) => {
        impl $trait for Sequence {
            type Ok = Value;
            type Error = CaptureError;

            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), CaptureError> {
                self.items.push(value.serialize(Capture)?);
                Ok(())
            }

            fn end(self) -> Result<Value, CaptureError> {
                Ok(wrap(self.variant, self.items.into()))
            }
        }
    };
}

array!(SerializeSeq, serialize_element);
array!(SerializeTuple, serialize_element);
array!(SerializeTupleStruct, serialize_field);
array!(SerializeTupleVariant, serialize_field);

struct Map {
    fields: Vec<(Cow<'static, str>, Value)>,
    key: Option<Cow<'static, str>>,
    variant: Option<&'static str>,
    raw: bool,
}

impl SerializeMap for Map {
    type Ok = Value;
    type Error = CaptureError;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), CaptureError> {
        let key = serde_json::to_value(key).map_err(CaptureError::custom)?;
        self.key = Some(match key {
            serde_json::Value::String(text) => Cow::Owned(text),
            serde_json::Value::Bool(true) => Cow::Borrowed("true"),
            serde_json::Value::Bool(false) => Cow::Borrowed("false"),
            serde_json::Value::Number(n) => Cow::Owned(n.to_string()),
            _ => return Err(CaptureError::custom("invalid object key")),
        });
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), CaptureError> {
        let key = self
            .key
            .take()
            .ok_or_else(|| CaptureError::custom("missing object key"))?;
        self.fields.push((key, value.serialize(Capture)?));
        Ok(())
    }

    fn end(self) -> Result<Value, CaptureError> {
        Ok(object(self.fields))
    }
}

impl SerializeStruct for Map {
    type Ok = Value;
    type Error = CaptureError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), CaptureError> {
        self.fields
            .push((Cow::Borrowed(key), value.serialize(Capture)?));
        Ok(())
    }

    fn end(self) -> Result<Value, CaptureError> {
        if self.raw {
            let text = self
                .fields
                .first()
                .and_then(|(_, v)| v.as_str())
                .ok_or_else(|| CaptureError::custom("invalid raw JSON"))?;
            let raw: serde_json::Value =
                serde_json::from_str(text).map_err(CaptureError::custom)?;
            if let serde_json::Value::Number(number) = raw {
                if let Some(n) = number.as_u64() {
                    return Ok(n.into());
                }
                if let Some(n) = number.as_i64() {
                    return Ok(n.into());
                }
                if number.is_f64()
                    && let Some(n) = number.as_f64()
                {
                    return Ok(n.into());
                }
                return Err(CaptureError::custom("number outside the event range"));
            }
            return raw.serialize(Capture);
        }
        Ok(wrap(self.variant, object(self.fields)))
    }
}

impl SerializeStructVariant for Map {
    type Ok = Value;
    type Error = CaptureError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), CaptureError> {
        SerializeStruct::serialize_field(self, key, value)
    }

    fn end(self) -> Result<Value, CaptureError> {
        SerializeStruct::end(self)
    }
}

fn object(fields: Vec<(Cow<'static, str>, Value)>) -> Value {
    Value::Object(Object::from_fields(fields))
}
