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
use serde_json::Error;

use crate::Event;
use crate::Value;
use crate::ValueVisitor;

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
