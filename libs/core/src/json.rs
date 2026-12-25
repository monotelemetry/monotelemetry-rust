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

use std::mem;

use serde_json::Error;
use serde_json::Map;
use serde_json::Value as Json;

use crate::Value;
use crate::ValueVisitor;

#[derive(Default)]
struct Capture {
    value: Json,
    key: String,
}

impl Value<'_> {
    pub fn to_owned_value(self) -> Json {
        let mut capture = Capture::default();
        match self.visit(&mut capture) {
            Ok(()) => capture.value,
            Err(_) => Json::Null,
        }
    }
}

impl Capture {
    fn push(&mut self, value: Json) {
        match &mut self.value {
            Json::Array(values) => values.push(value),
            Json::Object(fields) => {
                fields.insert(mem::take(&mut self.key), value);
            }
            slot => *slot = value,
        }
    }
}

macro_rules! capture_scalar {
    ($($visit:ident($ty:ty)),* $(,)?) => {$(
        fn $visit(&mut self, value: $ty) -> Result<(), Error> {
            self.push(value.into());
            Ok(())
        }
    )*};
}

impl ValueVisitor for Capture {
    type Error = Error;
    type State = Self;

    capture_scalar!(
        visit_bool(bool),
        visit_i64(i64),
        visit_u64(u64),
        visit_f64(f64),
        visit_str(&str)
    );

    fn visit_null(&mut self) -> Result<(), Error> {
        self.push(Json::Null);
        Ok(())
    }

    fn visit_seq_start(&mut self, len: Option<usize>) -> Result<Self, Error> {
        let items = Vec::with_capacity(len.unwrap_or_default().min(256));
        Ok(mem::replace(
            self,
            Self {
                value: Json::Array(items),
                key: String::new(),
            },
        ))
    }

    fn visit_seq_end(&mut self, parent: Self) -> Result<(), Error> {
        let child = mem::replace(self, parent);
        self.push(child.value);
        Ok(())
    }

    fn visit_map_start(&mut self, _: Option<usize>) -> Result<Self, Error> {
        Ok(mem::replace(
            self,
            Self {
                value: Json::Object(Map::new()),
                key: String::new(),
            },
        ))
    }

    fn visit_map_key(&mut self, key: &str) -> Result<(), Error> {
        self.key = key.to_owned();
        Ok(())
    }

    fn visit_map_end(&mut self, parent: Self) -> Result<(), Error> {
        self.visit_seq_end(parent)
    }
}
