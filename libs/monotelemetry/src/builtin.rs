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
use std::io;
use std::io::IsTerminal as _;
use std::io::Write as _;

use crate::Drain;
use crate::Event;
use crate::Sink;
use crate::json;
use crate::scope::Origin;
use crate::scope::origin;
use crate::sink::Route;
use crate::sink::warn;

thread_local! {
    static SCRATCH: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

fn with_buffer(write: impl FnOnce(&mut Vec<u8>)) {
    let mut bytes = SCRATCH.try_with(Cell::take).unwrap_or_default();
    bytes.clear();
    write(&mut bytes);
    if bytes.capacity() <= 16 * 1024 {
        let _ = SCRATCH.try_with(|slot| slot.set(bytes));
    }
}

pub struct MultiSink {
    sinks: Vec<Box<dyn Sink>>,
}

impl MultiSink {
    pub fn new(sinks: Vec<Box<dyn Sink>>) -> Self {
        Self { sinks }
    }
}

impl Sink for MultiSink {
    fn enabled(&self, name: &str) -> bool {
        self.sinks.iter().any(|sink| sink.enabled(name))
    }

    fn emit(&self, event: &Event<'_>) {
        let mut route = Route::default();
        if self.select(&event.name, &mut route) {
            self.deliver(event, &mut route);
        }
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        route.select(&self.sinks, name)
    }

    fn deliver(&self, event: &Event<'_>, route: &mut Route) {
        route.deliver(&self.sinks, event);
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        for sink in &self.sinks {
            sink.drain(drain);
        }
    }
}

#[derive(Clone)]
pub struct FilterSink<S, F, const BY_NAME: bool> {
    sink: S,
    accepts: F,
}

impl<S: Sink, F: Fn(&str) -> bool + Send + Sync + 'static> FilterSink<S, F, true> {
    pub fn by_name(sink: S, accepts: F) -> Self {
        Self { sink, accepts }
    }
}

impl<S: Sink, F: Fn(&str) -> bool + Send + Sync + 'static> Sink for FilterSink<S, F, true> {
    fn enabled(&self, name: &str) -> bool {
        (self.accepts)(name) && self.sink.enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        if (self.accepts)(&event.name) {
            self.sink.emit(event);
        }
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        (self.accepts)(name) && self.sink.select(name, route)
    }

    fn deliver(&self, event: &Event<'_>, route: &mut Route) {
        self.sink.deliver(event, route);
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.sink.drain(drain);
    }
}

impl<S: Sink, F: Fn(&Event<'_>) -> bool + Send + Sync + 'static> FilterSink<S, F, false> {
    pub fn by_event(sink: S, accepts: F) -> Self {
        Self { sink, accepts }
    }
}

impl<S: Sink, F: Fn(&Event<'_>) -> bool + Send + Sync + 'static> Sink for FilterSink<S, F, false> {
    fn enabled(&self, name: &str) -> bool {
        self.sink.enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        if (self.accepts)(event) {
            self.sink.emit(event);
        }
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        self.sink.select(name, route)
    }

    fn deliver(&self, event: &Event<'_>, route: &mut Route) {
        if (self.accepts)(event) {
            self.sink.deliver(event, route);
        }
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.sink.drain(drain);
    }
}

pub struct FnSink<F> {
    write: F,
}

impl<F: Fn(&Event<'_>) -> io::Result<()> + Send + Sync + 'static> FnSink<F> {
    pub fn new(write: F) -> Self {
        Self { write }
    }
}

impl<F: Fn(&Event<'_>) -> io::Result<()> + Send + Sync + 'static> Sink for FnSink<F> {
    fn emit(&self, event: &Event<'_>) {
        if let Err(error) = (self.write)(event) {
            warn(
                "FnSink",
                format_args!("could not write an event ({})", error.kind()),
            );
        }
    }
}

#[derive(Debug, Clone)]
pub struct TerminalSink {
    color: bool,
    show_source: bool,
}

impl Default for TerminalSink {
    fn default() -> Self {
        Self::new()
    }
}

impl TerminalSink {
    pub fn new() -> Self {
        Self {
            color: io::stderr().is_terminal() && std::env::var_os("NO_COLOR").is_none(),
            show_source: false,
        }
    }

    pub const fn color(mut self, color: bool) -> Self {
        self.color = color;
        self
    }

    pub const fn show_source(mut self, show: bool) -> Self {
        self.show_source = show;
        self
    }

    fn write_line(&self, line: &mut Vec<u8>, event: &Event<'_>) {
        let (label, skip_level) = match origin() {
            Origin::Log {
                level,
                explicit_level,
                ..
            } => (level, !explicit_level),
            Origin::Event => ("EVENT", false),
        };
        let color = match label {
            "ERROR" => 31,
            "WARN" => 33,
            "INFO" => 32,
            "DEBUG" => 35,
            "TRACE" => 90,
            _ => 36,
        };
        let _ = write!(line, "{} ", event.time);
        if self.color {
            let _ = write!(line, "\x1b[{color}m{label:5}\x1b[0m");
        } else {
            let _ = write!(line, "{label:5}");
        }
        write_label(line, &event.name);
        for (key, value) in event.body.unique() {
            if key == "level" && skip_level {
                continue;
            }
            write_label(line, key);
            line.push(b'=');
            json::write_value(line, value);
        }
        for (key, value) in event.source.unique() {
            if self.show_source || matches!(key, "component" | "code_location") {
                write_label(line, key);
                line.push(b'=');
                json::write_value(line, value);
            }
        }
        for (key, value) in event.context.iter() {
            write_label(line, key);
            let _ = write!(line, "={value:?}");
        }
        line.push(b'\n');
    }
}

fn write_label(line: &mut Vec<u8>, label: &str) {
    line.push(b' ');
    let mut start = 0;
    for (index, ch) in label.char_indices() {
        if ch.is_control() {
            line.extend_from_slice(&label.as_bytes()[start..index]);
            let _ = write!(line, "{}", ch.escape_debug());
            start = index + ch.len_utf8();
        }
    }
    line.extend_from_slice(&label.as_bytes()[start..]);
}

impl Sink for TerminalSink {
    fn emit(&self, event: &Event<'_>) {
        with_buffer(|line| {
            self.write_line(line, event);
            let _ = io::stderr().write_all(line);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Context;
    use crate::Fields;
    use crate::Timestamp;

    #[test]
    fn terminal_keeps_domain_fields_and_escapes_line_breaks() {
        let context = Context::new().with("post_id", "P42");
        let event = Event {
            name: "comment.posted".into(),
            time: Timestamp::UNIX_EPOCH,
            body: Fields(&[("level", "user".into()), ("note", "a\nb".into())]),
            source: Fields(&[("service", "comments".into()), ("component", "api".into())]),
            context: &context,
        };
        let mut bytes = Vec::new();
        let sink = TerminalSink::new().color(false);
        sink.write_line(&mut bytes, &event);
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            "1970-01-01T00:00:00Z EVENT comment.posted level=\"user\" note=\"a\\nb\" component=\"api\" post_id=\"P42\"\n"
        );
        let mut bytes = Vec::new();
        sink.show_source(true).write_line(&mut bytes, &event);
        assert!(
            String::from_utf8(bytes)
                .unwrap()
                .contains("service=\"comments\"")
        );
    }
}
