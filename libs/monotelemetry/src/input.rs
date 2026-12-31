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

use monotelemetry_core::Value;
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
use serde_json::Error;
use serde_json::Result;
use smol_str::SmolStr;

use crate::diagnostic::warn;

/// Captures a serializable field. A serialization error produces null and a diagnostic.
///
/// ```rust
/// # use monotelemetry::event::capture;
/// let methods = capture(&["GET", "POST"]);
/// assert_eq!(methods[1], "POST");
/// ```
#[inline(never)]
pub fn capture<T: Serialize + ?Sized>(value: &T) -> Value {
    match value.serialize(Capture) {
        Ok(value) => value,
        Err(_) => {
            warn("event", "could not serialize a field, using null", "");
            Value::NULL
        }
    }
}

struct Capture;

const MAX_INITIAL_CAPACITY: usize = 4096;

macro_rules! scalar {
    ($($method:ident: $ty:ty),*) => {$(
        fn $method(self, value: $ty) -> Result<Value> {
            Ok(value.into())
        }
    )*};
}

impl Serializer for Capture {
    type Ok = Value;
    type Error = Error;
    type SerializeSeq = Array;
    type SerializeTuple = Array;
    type SerializeTupleStruct = Array;
    type SerializeTupleVariant = Array;
    type SerializeMap = Object;
    type SerializeStruct = Object;
    type SerializeStructVariant = Object;

    scalar!(
        serialize_bool: bool,
        serialize_i8: i8, serialize_i16: i16, serialize_i32: i32, serialize_i64: i64,
        serialize_u8: u8, serialize_u16: u16, serialize_u32: u32, serialize_u64: u64,
        serialize_f32: f32, serialize_f64: f64, serialize_str: &str
    );

    fn serialize_i128(self, value: i128) -> Result<Value> {
        if value < 0 {
            return i64::try_from(value).map(Value::from).map_err(Error::custom);
        }
        self.serialize_u128(value as u128)
    }

    fn serialize_u128(self, value: u128) -> Result<Value> {
        u64::try_from(value).map(Value::from).map_err(Error::custom)
    }

    fn serialize_char(self, value: char) -> Result<Value> {
        self.serialize_str(value.encode_utf8(&mut [0; 4]))
    }

    fn serialize_bytes(self, bytes: &[u8]) -> Result<Value> {
        bytes.serialize(self)
    }

    fn serialize_none(self) -> Result<Value> {
        Ok(Value::NULL)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Value> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<Value> {
        Ok(Value::NULL)
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<Value> {
        Ok(Value::NULL)
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<Value> {
        Ok(Value::from_static(variant))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<Value> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Value> {
        Ok([(variant, value.serialize(self)?)].into_iter().collect())
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Array> {
        Ok(Array {
            items: Vec::with_capacity(len.unwrap_or_default().min(MAX_INITIAL_CAPACITY)),
            variant: None,
        })
    }

    fn serialize_tuple(self, len: usize) -> Result<Array> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_struct(self, _: &'static str, len: usize) -> Result<Array> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Array> {
        let mut array = self.serialize_seq(Some(len))?;
        array.variant = Some(variant);
        Ok(array)
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Object> {
        Ok(Object {
            fields: Vec::with_capacity(len.unwrap_or_default().min(MAX_INITIAL_CAPACITY)),
            key: None,
            variant: None,
            raw: false,
        })
    }

    fn serialize_struct(self, name: &'static str, len: usize) -> Result<Object> {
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
    ) -> Result<Object> {
        let mut object = self.serialize_map(Some(len))?;
        object.variant = Some(variant);
        Ok(object)
    }
}

struct Array {
    items: Vec<Value>,
    variant: Option<&'static str>,
}

fn wrap(variant: Option<&'static str>, value: Value) -> Value {
    match variant {
        Some(name) => [(name, value)].into_iter().collect(),
        None => value,
    }
}

macro_rules! array {
    ($trait:ident, $method:ident) => {
        impl $trait for Array {
            type Ok = Value;
            type Error = Error;

            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
                self.items.push(value.serialize(Capture)?);
                Ok(())
            }

            fn end(self) -> Result<Value> {
                Ok(wrap(self.variant, self.items.into()))
            }
        }
    };
}

array!(SerializeSeq, serialize_element);
array!(SerializeTuple, serialize_element);
array!(SerializeTupleStruct, serialize_field);
array!(SerializeTupleVariant, serialize_field);

struct Object {
    fields: Vec<(SmolStr, Value)>,
    key: Option<SmolStr>,
    variant: Option<&'static str>,
    raw: bool,
}

impl SerializeMap for Object {
    type Ok = Value;
    type Error = Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<()> {
        let key = key.serialize(Capture)?;
        self.key = Some(if let Some(text) = key.as_str() {
            SmolStr::new(text)
        } else if key.as_bool().is_some() || key.as_f64().is_some() {
            serde_json::to_string(&key)?.into()
        } else {
            return Err(Error::custom("invalid object key"));
        });
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        let key = self
            .key
            .take()
            .ok_or_else(|| Error::custom("missing object key"))?;
        self.fields.push((key, value.serialize(Capture)?));
        Ok(())
    }

    fn end(self) -> Result<Value> {
        Ok(self.fields.into_iter().collect())
    }
}

impl SerializeStruct for Object {
    type Ok = Value;
    type Error = Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<()> {
        self.fields
            .push((SmolStr::new_static(key), value.serialize(Capture)?));
        Ok(())
    }

    fn end(self) -> Result<Value> {
        if self.raw {
            let text = self
                .fields
                .first()
                .and_then(|(_, v)| v.as_str())
                .ok_or_else(|| Error::custom("invalid raw JSON"))?;
            let raw: serde_json::Value = serde_json::from_str(text)?;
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
                return Err(Error::custom("number outside the event range"));
            }
            return raw.serialize(Capture);
        }
        Ok(wrap(self.variant, self.fields.into_iter().collect()))
    }
}

impl SerializeStructVariant for Object {
    type Ok = Value;
    type Error = Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<()> {
        SerializeStruct::serialize_field(self, key, value)
    }

    fn end(self) -> Result<Value> {
        SerializeStruct::end(self)
    }
}
