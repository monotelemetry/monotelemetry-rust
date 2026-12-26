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

use serde::Serialize;
use serde_json::Error;
use serde_json::Map;
use serde_json::Value as Json;

use crate::Event;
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

struct Writer<'a> {
    buf: &'a mut Vec<u8>,
    comma: bool,
}

impl Writer<'_> {
    fn separate(&mut self) {
        if self.comma {
            self.buf.push(b',');
        }
        self.comma = true;
    }

    fn scalar(&mut self, value: impl Serialize) -> Result<(), Error> {
        self.separate();
        serde_json::to_writer(&mut self.buf, &value)
    }
}

impl ValueVisitor for Writer<'_> {
    type Error = Error;
    type State = ();

    fn visit_null(&mut self) -> Result<(), Error> {
        self.scalar(())
    }

    fn visit_bool(&mut self, value: bool) -> Result<(), Error> {
        self.scalar(value)
    }

    fn visit_i64(&mut self, value: i64) -> Result<(), Error> {
        self.scalar(value)
    }

    fn visit_u64(&mut self, value: u64) -> Result<(), Error> {
        self.scalar(value)
    }

    fn visit_f64(&mut self, value: f64) -> Result<(), Error> {
        self.scalar(value)
    }

    fn visit_str(&mut self, value: &str) -> Result<(), Error> {
        self.scalar(value)
    }

    fn visit_seq_start(&mut self, _: Option<usize>) -> Result<(), Error> {
        self.separate();
        self.buf.push(b'[');
        self.comma = false;
        Ok(())
    }

    fn visit_seq_end(&mut self, (): ()) -> Result<(), Error> {
        self.buf.push(b']');
        self.comma = true;
        Ok(())
    }

    fn visit_map_start(&mut self, _: Option<usize>) -> Result<(), Error> {
        self.separate();
        self.buf.push(b'{');
        self.comma = false;
        Ok(())
    }

    fn visit_map_key(&mut self, key: &str) -> Result<(), Error> {
        self.scalar(key)?;
        self.buf.push(b':');
        self.comma = false;
        Ok(())
    }

    fn visit_map_end(&mut self, (): ()) -> Result<(), Error> {
        self.buf.push(b'}');
        self.comma = true;
        Ok(())
    }
}

pub fn write_value(buf: &mut Vec<u8>, value: Value<'_>) {
    let start = buf.len();
    if value.visit(&mut Writer { buf, comma: false }).is_err() {
        buf.truncate(start);
        buf.extend_from_slice(b"null");
    }
}

pub fn write_event(buf: &mut Vec<u8>, event: &Event<'_>) -> Result<(), Error> {
    buf.extend_from_slice(br#"{"time":"#);
    serde_json::to_writer(&mut *buf, &event.time)?;
    buf.extend_from_slice(br#","name":"#);
    serde_json::to_writer(&mut *buf, &event.name)?;
    buf.extend_from_slice(br#","body":{"#);
    for (index, (key, value)) in event.body.unique().enumerate() {
        if index > 0 {
            buf.push(b',');
        }
        serde_json::to_writer(&mut *buf, key)?;
        buf.push(b':');
        write_value(buf, value);
    }
    buf.extend_from_slice(br#"},"source":"#);
    serde_json::to_writer(&mut *buf, &event.source)?;
    buf.extend_from_slice(br#","context":"#);
    serde_json::to_writer(&mut *buf, event.context)?;
    buf.extend_from_slice(b"}\n");
    Ok(())
}
