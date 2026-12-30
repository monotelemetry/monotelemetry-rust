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

use std::fmt;

use serde::Serialize;
use serde::Serializer;
use serde::ser;
use serde::ser::Error as _;
use serde_json::Error;
use serde_json::Map;
use serde_json::Value as Json;

use crate::diagnostic::warn;

const MAX_DEPTH: u8 = 64;
const MAX_NODES: usize = 4096;
const RAW_VALUE: &str = "$serde_json::private::RawValue";

pub trait Sealed {}

impl Sealed for String {}
impl<T: Serialize + ?Sized> Sealed for &T {}

#[doc(hidden)]
pub trait Input: Sealed + Sized {
    fn __monotelemetry_value(self) -> impl FnOnce() -> Json;
}

impl Input for String {
    fn __monotelemetry_value(self) -> impl FnOnce() -> Json {
        move || Json::String(self)
    }
}

impl<T: Serialize + ?Sized> Input for &T {
    fn __monotelemetry_value(self) -> impl FnOnce() -> Json {
        move || to_json(self)
    }
}

#[doc(hidden)]
#[inline(never)]
pub fn to_json<T: Serialize + ?Sized>(value: &T) -> Json {
    let mut capture = Capture {
        remaining: MAX_NODES,
        depth: MAX_DEPTH,
        wrappers: 0,
        key: false,
    };
    match capture.value(value) {
        Ok(value) => value,
        Err(_) => {
            warn("event", "could not serialize a field, using null");
            Json::Null
        }
    }
}

struct Capture {
    remaining: usize,
    depth: u8,
    wrappers: u8,
    key: bool,
}

impl Capture {
    #[inline]
    fn value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<Json, Error> {
        if self.remaining == 0 {
            return Err(Error::custom("too many values in field"));
        }
        self.remaining -= 1;
        value.serialize(self)
    }

    #[inline]
    fn transparent<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<Json, Error> {
        if self.wrappers >= MAX_DEPTH {
            return Err(Error::custom("too many wrappers in field"));
        }
        self.wrappers += 1;
        let result = value.serialize(&mut *self);
        self.wrappers -= 1;
        result
    }

    fn start(
        &mut self,
        array: bool,
        len: Option<usize>,
        variant: Option<&'static str>,
    ) -> Result<Container<'_>, Error> {
        if self.key {
            return Err(Error::custom("expected scalar map key"));
        }
        let cost = 1 + u8::from(variant.is_some());
        if self.depth < cost {
            return Ok(Container {
                capture: self,
                kind: Kind::Skipped,
                variant: None,
                key: None,
            });
        }
        self.depth -= cost;
        let kind = if array {
            Kind::Array(Vec::with_capacity(
                len.unwrap_or_default().min(self.remaining).min(256),
            ))
        } else {
            Kind::Object(Map::new())
        };
        Ok(Container {
            capture: self,
            kind,
            variant,
            key: None,
        })
    }
}

enum Kind {
    Array(Vec<Json>),
    Object(Map<String, Json>),
    Encoded(Json),
    Skipped,
}

struct Container<'a> {
    capture: &'a mut Capture,
    kind: Kind,
    variant: Option<&'static str>,
    key: Option<String>,
}

impl Container<'_> {
    fn finish(self) -> Result<Json, Error> {
        if self.key.is_some() {
            return Err(Error::custom("map key without value"));
        }
        let value = match self.kind {
            Kind::Skipped => return Ok(Json::Null),
            Kind::Encoded(value) => return Ok(value),
            Kind::Array(items) => Json::Array(items),
            Kind::Object(fields) => Json::Object(fields),
        };
        self.capture.depth += 1 + u8::from(self.variant.is_some());
        match self.variant {
            Some(name) => Ok(Json::Object([(name.into(), value)].into_iter().collect())),
            None => Ok(value),
        }
    }
}

macro_rules! scalar {
    ($($method:ident($ty:ty)),* $(,)?) => {$(
        #[inline]
        fn $method(self, value: $ty) -> Result<Json, Error> {
            if self.key {
                return self.collect_str(&value);
            }
            Ok(value.into())
        }
    )*};
}

impl<'a> Serializer for &'a mut Capture {
    type Ok = Json;
    type Error = Error;
    type SerializeSeq = Container<'a>;
    type SerializeTuple = Self::SerializeSeq;
    type SerializeTupleStruct = Self::SerializeSeq;
    type SerializeTupleVariant = Self::SerializeSeq;
    type SerializeMap = Self::SerializeSeq;
    type SerializeStruct = Self::SerializeSeq;
    type SerializeStructVariant = Self::SerializeSeq;

    scalar!(
        serialize_bool(bool),
        serialize_u8(u8),
        serialize_u16(u16),
        serialize_u32(u32),
        serialize_u64(u64),
        serialize_i8(i8),
        serialize_i16(i16),
        serialize_i32(i32),
        serialize_i64(i64),
    );

    fn serialize_i128(self, value: i128) -> Result<Json, Error> {
        if let Ok(v) = i64::try_from(value) {
            self.serialize_i64(v)
        } else if let Ok(v) = u64::try_from(value) {
            self.serialize_u64(v)
        } else {
            self.collect_str(&value)
        }
    }

    fn serialize_u128(self, value: u128) -> Result<Json, Error> {
        if let Ok(v) = u64::try_from(value) {
            self.serialize_u64(v)
        } else {
            self.collect_str(&value)
        }
    }

    #[inline]
    fn serialize_f32(self, value: f32) -> Result<Json, Error> {
        self.serialize_f64(value.into())
    }

    #[inline]
    fn serialize_f64(self, value: f64) -> Result<Json, Error> {
        if !value.is_finite() {
            return self.serialize_none();
        }
        if self.key {
            return self.collect_str(&value);
        }
        Ok(value.into())
    }

    #[inline]
    fn serialize_char(self, value: char) -> Result<Json, Error> {
        self.serialize_str(value.encode_utf8(&mut [0; 4]))
    }

    #[inline]
    fn serialize_str(self, value: &str) -> Result<Json, Error> {
        Ok(value.into())
    }

    #[inline]
    fn collect_str<T: fmt::Display + ?Sized>(self, value: &T) -> Result<Json, Error> {
        let mut text = String::new();
        fmt::write(&mut text, format_args!("{value}")).map_err(Error::custom)?;
        Ok(Json::String(text))
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<Json, Error> {
        if self.depth == 0 {
            return self.serialize_none();
        }
        self.collect_seq(value)
    }

    #[inline]
    fn serialize_none(self) -> Result<Json, Error> {
        if self.key {
            return Err(Error::custom("expected scalar map key"));
        }
        Ok(Json::Null)
    }

    #[inline]
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Json, Error> {
        self.transparent(value)
    }

    #[inline]
    fn serialize_unit(self) -> Result<Json, Error> {
        self.serialize_none()
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<Json, Error> {
        self.serialize_none()
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<Json, Error> {
        self.serialize_str(variant)
    }

    #[inline]
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<Json, Error> {
        self.transparent(value)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Json, Error> {
        let mut map = self.serialize_map(Some(1))?;
        ser::SerializeMap::serialize_entry(&mut map, variant, value)?;
        map.finish()
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Error> {
        self.start(true, len, None)
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, Error> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_struct(
        self,
        _: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Error> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, Error> {
        self.start(true, Some(len), Some(name))
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, Error> {
        self.start(false, len, None)
    }

    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, Error> {
        if matches!(name, "$serde_json::private::Number" | RAW_VALUE) && len == 1 && !self.key {
            return Ok(Container {
                capture: self,
                kind: Kind::Encoded(Json::Null),
                variant: None,
                key: None,
            });
        }
        self.serialize_map(Some(len))
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, Error> {
        self.start(false, Some(len), Some(name))
    }
}

macro_rules! sequence {
    ($($trait:ident::$method:ident),*) => {$(
        impl ser::$trait for Container<'_> {
            type Ok = Json;
            type Error = Error;

            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
                if let Kind::Array(out) = &mut self.kind {
                    out.push(self.capture.value(value)?);
                }
                Ok(())
            }

            fn end(self) -> Result<Json, Error> {
                self.finish()
            }
        }
    )*};
}

sequence!(
    SerializeSeq::serialize_element,
    SerializeTuple::serialize_element,
    SerializeTupleStruct::serialize_field,
    SerializeTupleVariant::serialize_field
);

impl ser::SerializeMap for Container<'_> {
    type Ok = Json;
    type Error = Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Error> {
        if matches!(self.kind, Kind::Skipped) {
            return Ok(());
        }
        if self.key.is_some() {
            return Err(Error::custom("map key without value"));
        }
        self.capture.key = true;
        let result = key.serialize(&mut *self.capture);
        self.capture.key = false;
        let Json::String(key) = result? else {
            return Err(Error::custom("expected scalar map key"));
        };
        self.key = Some(key);
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        if let Kind::Object(map) = &mut self.kind {
            let Some(key) = self.key.take() else {
                return Err(Error::custom("map value without key"));
            };
            map.insert(key, self.capture.value(value)?);
        }
        Ok(())
    }

    fn end(self) -> Result<Json, Error> {
        self.finish()
    }
}

macro_rules! object {
    ($($trait:ident),*) => {$(
        impl ser::$trait for Container<'_> {
            type Ok = Json;
            type Error = Error;

            fn serialize_field<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result<(), Error> {
                match &mut self.kind {
                    Kind::Object(map) => {map.insert(key.into(), self.capture.value(value)?);}
                    Kind::Encoded(out) => {
                        let Json::String(text) = self.capture.transparent(value)? else {
                            return Err(Error::custom("expected encoded JSON"));
                        };
                        *out = if key == RAW_VALUE {
                            serde_json::from_str::<Json>(&text)?.serialize(&mut *self.capture)?
                        } else if let Ok(integer) = text.parse::<i128>() {
                            self.capture.serialize_i128(integer)?
                        } else if text.contains(['.', 'e', 'E']) {
                            self.capture.serialize_f64(text.parse().map_err(Error::custom)?)?
                        } else {
                            Json::String(text)
                        };
                    }
                    _ => {}
                }
                Ok(())
            }

            fn end(self) -> Result<Json, Error> {
                self.finish()
            }
        }
    )*};
}

object!(SerializeStruct, SerializeStructVariant);
