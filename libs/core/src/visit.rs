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

use std::cell::Cell;
use std::fmt;

use serde::Serialize;
use serde::Serializer;
use serde::ser;
use serde::ser::Error as _;

use crate::Fields;
use crate::Value;

const MAX_DEPTH: u8 = 64;
const MAX_NODES: usize = 4096;

thread_local! {
    static IN_SERDE: Cell<bool> = const { Cell::new(false) };
    static FORMATTED: Cell<String> = const { Cell::new(String::new()) };
}

impl Serialize for Value<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match *self {
            Self::Null => serializer.serialize_none(),
            Self::Bool(b) => serializer.serialize_bool(b),
            Self::Int(n) => serializer.serialize_i64(n),
            Self::Uint(n) => serializer.serialize_u64(n),
            Self::Float(n) if n.is_finite() => serializer.serialize_f64(n),
            Self::Float(_) => serializer.serialize_none(),
            Self::Str(s) => serializer.serialize_str(s),
            _ if !IN_SERDE.get() => self.to_owned_value().serialize(serializer),
            Self::Fmt(args) => serializer.collect_str(&args),
            Self::Display(value) => serializer.collect_str(value),
            Self::Debug(value) => serializer.collect_str(&format_args!("{value:?}")),
            Self::Array(values) => values.serialize(serializer),
            Self::Object(entries) => Fields(entries).serialize(serializer),
            Self::Serde(value) => serializer.serialize_newtype_struct("Value", value),
        }
    }
}

/// Consumes a value one component at a time. A sequence or map begins with a start callback and
/// finishes with the corresponding saved state. Callback errors stop traversal.
///
/// ```rust
/// # use monotelemetry_core::ValueVisitor;
/// fn write_size<V: ValueVisitor>(out: &mut V, bytes: u64) -> Result<(), V::Error> {
///     let state = out.visit_map_start(Some(1))?;
///     out.visit_map_key("size_bytes")?;
///     out.visit_u64(bytes)?;
///     out.visit_map_end(state)
/// }
/// ```
pub trait ValueVisitor {
    /// Error returned by a failed callback or invalid input.
    type Error: ser::Error;
    /// State saved at the start of each container and returned to its end callback.
    type State;

    /// Receives a null value, including a non-finite float.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_null<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     out.visit_null()
    /// }
    /// ```
    fn visit_null(&mut self) -> Result<(), Self::Error>;
    /// Receives a boolean.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_bool<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     out.visit_bool(true)
    /// }
    /// ```
    fn visit_bool(&mut self, value: bool) -> Result<(), Self::Error>;
    /// Receives a signed integer.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_i64<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     out.visit_i64(-1)
    /// }
    /// ```
    fn visit_i64(&mut self, value: i64) -> Result<(), Self::Error>;
    /// Receives an unsigned integer.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_u64<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     out.visit_u64(4096)
    /// }
    /// ```
    fn visit_u64(&mut self, value: u64) -> Result<(), Self::Error>;
    /// Receives a finite floating-point number.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_f64<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     out.visit_f64(0.75)
    /// }
    /// ```
    fn visit_f64(&mut self, value: f64) -> Result<(), Self::Error>;
    /// Receives a text value. Copy it if the visitor needs to keep it.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_str<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     out.visit_str("application/pdf")
    /// }
    /// ```
    fn visit_str(&mut self, value: &str) -> Result<(), Self::Error>;
    /// Opens a sequence with a length hint when available. Save the returned state until the
    /// matching end.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_seq_start<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     let state = out.visit_seq_start(Some(1))?;
    ///     out.visit_str("pdf")?;
    ///     out.visit_seq_end(state)
    /// }
    /// ```
    fn visit_seq_start(&mut self, len: Option<usize>) -> Result<Self::State, Self::Error>;
    /// Closes the sequence associated with this state.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_seq_end<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     let state = out.visit_seq_start(None)?;
    ///     out.visit_seq_end(state)
    /// }
    /// ```
    fn visit_seq_end(&mut self, state: Self::State) -> Result<(), Self::Error>;
    /// Opens an object with a field count hint when available.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_map_start<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     let state = out.visit_map_start(Some(1))?;
    ///     out.visit_map_key("cached")?;
    ///     out.visit_bool(true)?;
    ///     out.visit_map_end(state)
    /// }
    /// ```
    fn visit_map_start(&mut self, len: Option<usize>) -> Result<Self::State, Self::Error>;
    /// Supplies the key for the value that follows.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_map_key<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     let state = out.visit_map_start(None)?;
    ///     out.visit_map_key("size_bytes")?;
    ///     out.visit_u64(4096)?;
    ///     out.visit_map_end(state)
    /// }
    /// ```
    fn visit_map_key(&mut self, key: &str) -> Result<(), Self::Error>;
    /// Closes the object associated with this state.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_map_end<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     let state = out.visit_map_start(Some(0))?;
    ///     out.visit_map_end(state)
    /// }
    /// ```
    fn visit_map_end(&mut self, state: Self::State) -> Result<(), Self::Error>;

    /// Limits nesting during traversal. The default and upper bound are 64 levels.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn allows_objects(visitor: &impl ValueVisitor) -> bool {
    ///     visitor.max_depth() > 0
    /// }
    /// ```
    fn max_depth(&self) -> u8 {
        MAX_DEPTH
    }

    /// Formats text as a map key when `key` is true and as a string value otherwise.
    ///
    /// ```rust
    /// # use monotelemetry_core::ValueVisitor;
    /// fn write_fmt<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     out.visit_fmt(format_args!("part-{}", 42), false)
    /// }
    /// ```
    fn visit_fmt(&mut self, args: fmt::Arguments<'_>, key: bool) -> Result<(), Self::Error> {
        let mut visit = |text: &str| {
            if key {
                self.visit_map_key(text)
            } else {
                self.visit_str(text)
            }
        };
        if let Some(text) = args.as_str() {
            return visit(text);
        }
        let mut text = FORMATTED.try_with(Cell::take).unwrap_or_default();
        text.clear();
        fmt::write(&mut text, args).map_err(Self::Error::custom)?;
        let result = visit(&text);
        if text.capacity() <= 16 * 1024 {
            let _ = FORMATTED.try_with(|slot| slot.set(text));
        }
        result
    }
}

impl Value<'_> {
    /// Walks the value, stopping on a visitor error. Containers beyond the depth limit become null.
    /// A traversal exceeding the value budget returns an error.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Value, ValueVisitor};
    /// fn write_tags<V: ValueVisitor>(out: &mut V) -> Result<(), V::Error> {
    ///     Value::Array(&[Value::Str("pdf")]).visit(out)
    /// }
    /// ```
    #[inline]
    pub fn visit<V: ValueVisitor>(self, visitor: &mut V) -> Result<(), V::Error> {
        let depth = visitor.max_depth().min(MAX_DEPTH);
        let mut remaining = MAX_NODES;
        self.walk(visitor, depth, &mut remaining)
    }

    #[inline]
    fn walk<V: ValueVisitor>(
        self,
        visitor: &mut V,
        depth: u8,
        remaining: &mut usize,
    ) -> Result<(), V::Error> {
        if *remaining == 0 {
            return Err(V::Error::custom("too many values in field"));
        }
        *remaining -= 1;
        match self {
            Self::Null => visitor.visit_null(),
            Self::Bool(value) => visitor.visit_bool(value),
            Self::Int(value) => visitor.visit_i64(value),
            Self::Uint(value) => visitor.visit_u64(value),
            Self::Float(value) if value.is_finite() => visitor.visit_f64(value),
            Self::Float(_) => visitor.visit_null(),
            Self::Str(value) => visitor.visit_str(value),
            Self::Fmt(args) => visitor.visit_fmt(args, false),
            Self::Display(value) => visitor.visit_fmt(format_args!("{value}"), false),
            Self::Debug(value) => visitor.visit_fmt(format_args!("{value:?}"), false),
            Self::Array(_) | Self::Object(_) if depth == 0 => visitor.visit_null(),
            Self::Array(items) => {
                let state = visitor.visit_seq_start(Some(items.len().min(*remaining)))?;
                for value in items {
                    value.walk(visitor, depth - 1, remaining)?;
                }
                visitor.visit_seq_end(state)
            }
            Self::Object(items) => {
                if items.len() > MAX_NODES {
                    return Err(V::Error::custom("too many values in field"));
                }
                let state = visitor.visit_map_start(None)?;
                for (key, value) in Fields(items).unique() {
                    visitor.visit_map_key(key)?;
                    value.walk(visitor, depth - 1, remaining)?;
                }
                visitor.visit_map_end(state)
            }
            Self::Serde(value) => {
                struct Restore(bool);

                impl Drop for Restore {
                    fn drop(&mut self) {
                        IN_SERDE.set(self.0);
                    }
                }

                let _restore = Restore(IN_SERDE.replace(true));
                let mut walk = Walker {
                    visitor,
                    remaining: *remaining,
                    depth,
                    wrappers: 0,
                    key: false,
                };
                value.serialize(&mut walk)?;
                *remaining = walk.remaining;
                Ok(())
            }
        }
    }
}

struct Walker<'a, V> {
    visitor: &'a mut V,
    remaining: usize,
    depth: u8,
    wrappers: u8,
    key: bool,
}

enum ContainerKind<T> {
    Array(T),
    Object(T),
    JsonNumber,
    Skipped,
}

struct Container<'a, 'v, V: ValueVisitor> {
    walk: &'a mut Walker<'v, V>,
    kind: ContainerKind<V::State>,
    variant: Option<V::State>,
    pending_key: bool,
}

impl<'v, V: ValueVisitor> Walker<'v, V> {
    fn child<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), V::Error> {
        if self.remaining == 0 {
            return Err(V::Error::custom("too many values in field"));
        }
        self.remaining -= 1;
        value.serialize(&mut *self)
    }

    fn transparent<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), V::Error> {
        if self.wrappers >= MAX_DEPTH {
            return Err(V::Error::custom("too many wrappers in field"));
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
        variant: Option<&str>,
    ) -> Result<Container<'_, 'v, V>, V::Error> {
        if self.key {
            return Err(V::Error::custom("expected scalar map key"));
        }
        if self.depth <= u8::from(variant.is_some()) {
            self.visitor.visit_null()?;
            return Ok(Container {
                walk: self,
                kind: ContainerKind::Skipped,
                variant: None,
                pending_key: false,
            });
        }
        let variant = if let Some(name) = variant {
            self.depth -= 1;
            let parent = self.visitor.visit_map_start(Some(1))?;
            self.visitor.visit_map_key(name)?;
            Some(parent)
        } else {
            None
        };
        self.depth -= 1;
        let len = len.map(|n| n.min(self.remaining));
        let kind = if array {
            ContainerKind::Array(self.visitor.visit_seq_start(len)?)
        } else {
            ContainerKind::Object(self.visitor.visit_map_start(len)?)
        };
        Ok(Container {
            walk: self,
            kind,
            variant,
            pending_key: false,
        })
    }
}

impl<V: ValueVisitor> Container<'_, '_, V> {
    fn finish(self) -> Result<(), V::Error> {
        if self.pending_key {
            return Err(V::Error::custom("map key without value"));
        }
        match self.kind {
            ContainerKind::Skipped | ContainerKind::JsonNumber => return Ok(()),
            ContainerKind::Array(state) => self.walk.visitor.visit_seq_end(state)?,
            ContainerKind::Object(state) => self.walk.visitor.visit_map_end(state)?,
        }
        self.walk.depth += 1;
        if let Some(outer) = self.variant {
            self.walk.visitor.visit_map_end(outer)?;
            self.walk.depth += 1;
        }
        Ok(())
    }
}

macro_rules! scalar {
    ($($method:ident($ty:ty) => $visit:ident),* $(,)?) => {$(
        fn $method(self, value: $ty) -> Result<(), V::Error> {
            if self.key {
                return self.collect_str(&value);
            }
            self.visitor.$visit(value.into())
        }
    )*};
}

impl<'a, 'v, V: ValueVisitor> Serializer for &'a mut Walker<'v, V> {
    type Ok = ();
    type Error = V::Error;
    type SerializeSeq = Container<'a, 'v, V>;
    type SerializeTuple = Self::SerializeSeq;
    type SerializeTupleStruct = Self::SerializeSeq;
    type SerializeTupleVariant = Self::SerializeSeq;
    type SerializeMap = Self::SerializeSeq;
    type SerializeStruct = Self::SerializeSeq;
    type SerializeStructVariant = Self::SerializeSeq;

    scalar!(
        serialize_bool(bool) => visit_bool,
        serialize_u8(u8) => visit_u64,
        serialize_u16(u16) => visit_u64,
        serialize_u32(u32) => visit_u64,
        serialize_u64(u64) => visit_u64,
        serialize_i8(i8) => visit_i64,
        serialize_i16(i16) => visit_i64,
        serialize_i32(i32) => visit_i64,
        serialize_i64(i64) => visit_i64,
    );

    fn serialize_i128(self, value: i128) -> Result<(), V::Error> {
        if let Ok(v) = i64::try_from(value) {
            self.serialize_i64(v)
        } else if let Ok(v) = u64::try_from(value) {
            self.serialize_u64(v)
        } else {
            self.collect_str(&value)
        }
    }

    fn serialize_u128(self, value: u128) -> Result<(), V::Error> {
        if let Ok(v) = u64::try_from(value) {
            self.serialize_u64(v)
        } else {
            self.collect_str(&value)
        }
    }

    fn serialize_f32(self, value: f32) -> Result<(), V::Error> {
        self.serialize_f64(value.into())
    }

    fn serialize_f64(self, value: f64) -> Result<(), V::Error> {
        if !value.is_finite() {
            return self.serialize_none();
        }
        if self.key {
            return self.collect_str(&value);
        }
        self.visitor.visit_f64(value)
    }

    fn serialize_char(self, value: char) -> Result<(), V::Error> {
        self.serialize_str(value.encode_utf8(&mut [0; 4]))
    }

    fn serialize_str(self, value: &str) -> Result<(), V::Error> {
        if self.key {
            self.visitor.visit_map_key(value)
        } else {
            self.visitor.visit_str(value)
        }
    }

    fn collect_str<T: fmt::Display + ?Sized>(self, value: &T) -> Result<(), V::Error> {
        self.visitor.visit_fmt(format_args!("{value}"), self.key)
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<(), V::Error> {
        let mut seq = self.serialize_seq(Some(value.len()))?;
        if !matches!(seq.kind, ContainerKind::Skipped) {
            for byte in value {
                ser::SerializeSeq::serialize_element(&mut seq, byte)?;
            }
        }
        seq.finish()
    }

    fn serialize_none(self) -> Result<(), V::Error> {
        if self.key {
            return Err(V::Error::custom("expected scalar map key"));
        }
        self.visitor.visit_null()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), V::Error> {
        self.transparent(value)
    }

    fn serialize_unit(self) -> Result<(), V::Error> {
        self.serialize_none()
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<(), V::Error> {
        self.serialize_none()
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<(), V::Error> {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<(), V::Error> {
        self.transparent(value)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<(), V::Error> {
        let mut map = self.serialize_map(Some(1))?;
        ser::SerializeMap::serialize_entry(&mut map, variant, value)?;
        map.finish()
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, V::Error> {
        self.start(true, len, None)
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, V::Error> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_struct(
        self,
        _: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, V::Error> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, V::Error> {
        self.start(true, Some(len), Some(name))
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, V::Error> {
        self.start(false, len, None)
    }

    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, V::Error> {
        if name == "$serde_json::private::Number" && len == 1 && !self.key {
            return Ok(Container {
                walk: self,
                kind: ContainerKind::JsonNumber,
                variant: None,
                pending_key: false,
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
    ) -> Result<Self::SerializeStructVariant, V::Error> {
        self.start(false, Some(len), Some(name))
    }
}

macro_rules! sequence {
    ($($trait:ident::$method:ident),*) => {$(
        impl<V: ValueVisitor> ser::$trait for Container<'_, '_, V> {
            type Ok = ();
            type Error = V::Error;

            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), V::Error> {
                if matches!(self.kind, ContainerKind::Skipped) {
                    return Ok(());
                }
                self.walk.child(value)
            }

            fn end(self) -> Result<(), V::Error> {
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

impl<V: ValueVisitor> ser::SerializeMap for Container<'_, '_, V> {
    type Ok = ();
    type Error = V::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), V::Error> {
        if matches!(self.kind, ContainerKind::Skipped) {
            return Ok(());
        }
        if self.pending_key {
            return Err(V::Error::custom("map key without value"));
        }
        self.walk.key = true;
        let result = key.serialize(&mut *self.walk);
        self.walk.key = false;
        self.pending_key = true;
        result
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), V::Error> {
        if matches!(self.kind, ContainerKind::Skipped) {
            return Ok(());
        }
        if !self.pending_key {
            return Err(V::Error::custom("map value without key"));
        }
        self.pending_key = false;
        self.walk.child(value)
    }

    fn end(self) -> Result<(), V::Error> {
        self.finish()
    }
}

macro_rules! object {
    ($($trait:ident),*) => {$(
        impl<V: ValueVisitor> ser::$trait for Container<'_, '_, V> {
            type Ok = ();
            type Error = V::Error;

            fn serialize_field<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result<(), V::Error> {
                if matches!(self.kind, ContainerKind::Skipped) {
                    return Ok(());
                }
                if matches!(self.kind, ContainerKind::JsonNumber) {
                    let raw = serde_json::to_value(value).map_err(V::Error::custom)?;
                    let Some(number) = raw.as_str() else {
                        return Err(V::Error::custom("expected a JSON number"));
                    };
                    if let Ok(integer) = number.parse::<i128>() {
                        return self.walk.serialize_i128(integer);
                    }
                    if number.contains(['.', 'e', 'E']) {
                        return self.walk.serialize_f64(number.parse().map_err(V::Error::custom)?);
                    }
                    return self.walk.serialize_str(number);
                }
                self.walk.visitor.visit_map_key(key)?;
                self.walk.child(value)
            }

            fn end(self) -> Result<(), V::Error> {
                self.finish()
            }
        }
    )*};
}

object!(SerializeStruct, SerializeStructVariant);
