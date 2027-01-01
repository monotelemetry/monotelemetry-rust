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

use monotelemetry_core::event::Value;
use serde::Serialize;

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
    match monotelemetry_value::to_value(value) {
        Ok(value) => value,
        Err(_) => {
            warn("event", "could not serialize a field, using null", "");
            Value::Null
        }
    }
}
