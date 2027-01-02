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

/// A JSON number. Integers retain their full precision across the `i64` and `u64` ranges.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(transparent)]
pub struct Number(Repr);

impl Eq for Number {}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(untagged)]
enum Repr {
    Negative(i64),
    Unsigned(u64),
    Float(f64),
}

impl Number {
    /// Returns `None` for infinity and NaN.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Number;
    /// assert!(Number::from_f64(f64::NAN).is_none());
    /// ```
    pub fn from_f64(n: f64) -> Option<Self> {
        if n.is_finite() {
            Some(Self(Repr::Float(n)))
        } else {
            None
        }
    }

    /// Reads an integer that fits in `i64`.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Number;
    /// assert_eq!(Number::from(u64::MAX).as_i64(), None);
    /// ```
    pub fn as_i64(&self) -> Option<i64> {
        match self.0 {
            Repr::Negative(n) => Some(n),
            Repr::Unsigned(n) => i64::try_from(n).ok(),
            Repr::Float(_) => None,
        }
    }

    /// Reads a nonnegative integer.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Number;
    /// assert_eq!(Number::from(42).as_u64(), Some(42));
    /// ```
    pub fn as_u64(&self) -> Option<u64> {
        match self.0 {
            Repr::Unsigned(n) => Some(n),
            _ => None,
        }
    }

    /// Converts to `f64`. Large integers may lose precision.
    ///
    /// ```rust
    /// # use monotelemetry_core::event::Number;
    /// assert_eq!(Number::from(42).as_f64(), 42.0);
    /// ```
    pub fn as_f64(&self) -> f64 {
        match self.0 {
            Repr::Negative(n) => n as f64,
            Repr::Unsigned(n) => n as f64,
            Repr::Float(n) => n,
        }
    }
}

impl From<i64> for Number {
    fn from(n: i64) -> Self {
        if n < 0 {
            Self(Repr::Negative(n))
        } else {
            Self(Repr::Unsigned(n as u64))
        }
    }
}

impl From<u64> for Number {
    fn from(n: u64) -> Self {
        Self(Repr::Unsigned(n))
    }
}

macro_rules! integers {
    ($wide:ty, $($t:ty),*) => {$(
        impl From<$t> for Number {
            fn from(n: $t) -> Self {
                Self::from(n as $wide)
            }
        }
    )*};
}

integers!(i64, i8, i16, i32, isize);
integers!(u64, u8, u16, u32, usize);
