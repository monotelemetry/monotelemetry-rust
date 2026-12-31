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

use serde::Serialize;
use serde_json::Value as Json;

use crate::diagnostic::warn;

pub trait Sealed {}

impl Sealed for String {}
impl Sealed for Json {}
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

impl Input for Json {
    fn __monotelemetry_value(self) -> impl FnOnce() -> Json {
        move || self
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
    match serde_json::to_value(value) {
        Ok(value) => value,
        Err(_) => {
            warn("event", "could not serialize a field, using null", "");
            Json::Null
        }
    }
}
