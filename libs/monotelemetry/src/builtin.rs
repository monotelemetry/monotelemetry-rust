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

use crate::__private::Origin;
use crate::__private::Route;
use crate::__private::origin;
use crate::__private::write_value;
use crate::Drain;
use crate::Event;
use crate::Sink;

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

/// Routes accepted events to one output. Choose a name filter to avoid building unwanted events or
/// an event filter to inspect their fields.
///
/// ```rust
/// use monotelemetry::FilterSink;
/// use monotelemetry::TerminalSink;
/// let files = FilterSink::by_name(TerminalSink::new(), |name| name.starts_with("file."));
/// monotelemetry::init("uploads", files).unwrap();
/// ```
#[derive(Clone)]
pub struct FilterSink<S, F, const BY_NAME: bool> {
    sink: S,
    accepts: F,
}

impl<S: Sink, F: Fn(&str) -> bool + Send + Sync + 'static> FilterSink<S, F, true> {
    /// Checks the name before evaluating body expressions. Other sinks can still request the event.
    ///
    /// ```rust
    /// use monotelemetry::FilterSink;
    /// use monotelemetry::TerminalSink;
    /// let sink = FilterSink::by_name(TerminalSink::new(), |name| name != "file.scanned");
    /// monotelemetry::init("uploads", sink).unwrap();
    /// monotelemetry::event!("file.uploaded", size_bytes = 4096);
    /// ```
    pub fn by_name(sink: S, accepts: F) -> Self {
        Self { sink, accepts }
    }
}

impl<S: Sink, F: Fn(&str) -> bool + Send + Sync + 'static> Sink for FilterSink<S, F, true> {
    fn enabled(&self, name: &str) -> bool {
        (self.accepts)(name) && self.sink.enabled(name)
    }

    fn emit(&self, event: Event) {
        if (self.accepts)(event.name) {
            self.sink.emit(event);
        }
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        (self.accepts)(name) && self.sink.select(name, route)
    }

    fn deliver(&self, event: Event, route: &mut Route) {
        self.sink.deliver(event, route);
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.sink.drain(drain);
    }
}

impl<S: Sink, F: Fn(&Event) -> bool + Send + Sync + 'static> FilterSink<S, F, false> {
    /// Checks the complete event, including context, source and body.
    ///
    /// ```rust
    /// use monotelemetry::FilterSink;
    /// use monotelemetry::TerminalSink;
    /// let sink = FilterSink::by_event(TerminalSink::new(), |event| {
    ///     event
    ///         .body
    ///         .get("page_count")
    ///         .and_then(|v| v.as_u64())
    ///         .unwrap_or(0)
    ///         > 10
    /// });
    /// monotelemetry::init("uploads", sink).unwrap();
    /// monotelemetry::event!("file.indexed", page_count = 12);
    /// ```
    pub fn by_event(sink: S, accepts: F) -> Self {
        Self { sink, accepts }
    }
}

impl<S: Sink, F: Fn(&Event) -> bool + Send + Sync + 'static> Sink for FilterSink<S, F, false> {
    fn enabled(&self, name: &str) -> bool {
        self.sink.enabled(name)
    }

    fn emit(&self, event: Event) {
        if (self.accepts)(&event) {
            self.sink.emit(event);
        }
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        self.sink.select(name, route)
    }

    fn deliver(&self, event: Event, route: &mut Route) {
        if (self.accepts)(&event) {
            self.sink.deliver(event, route);
        }
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.sink.drain(drain);
    }
}

/// Transforms an owned event for one output. Sibling outputs receive the original event.
///
/// ```rust
/// use monotelemetry::MapSink;
/// use monotelemetry::TerminalSink;
/// let sink = MapSink::new(TerminalSink::new(), |mut event| {
///     event.body.remove("path");
///     event
/// });
/// monotelemetry::init("uploads", sink).unwrap();
/// ```
#[derive(Clone)]
pub struct MapSink<S, F> {
    sink: S,
    map: F,
}

impl<S: Sink, F: Fn(Event) -> Event + Send + Sync + 'static> MapSink<S, F> {
    /// Applies the transformation before selecting the inner sink, so an inner name filter sees the
    /// updated name.
    ///
    /// ```rust
    /// use monotelemetry::FilterSink;
    /// use monotelemetry::MapSink;
    /// use monotelemetry::TerminalSink;
    /// let files = FilterSink::by_name(TerminalSink::new(), |name| name == "file.uploaded");
    /// let sink = MapSink::new(files, |mut event| {
    ///     if event.name == "upload.completed" {
    ///         event.name = "file.uploaded";
    ///     }
    ///     event
    /// });
    /// monotelemetry::init("uploads", sink).unwrap();
    /// monotelemetry::event!("upload.completed");
    /// ```
    pub fn new(sink: S, map: F) -> Self {
        Self { sink, map }
    }
}

impl<S: Sink, F: Fn(Event) -> Event + Send + Sync + 'static> Sink for MapSink<S, F> {
    fn emit(&self, event: Event) {
        self.deliver(event, &mut Route::default());
    }

    fn deliver(&self, event: Event, route: &mut Route) {
        let event = (self.map)(event);
        if self.sink.select(event.name, route) {
            self.sink.deliver(event, route);
        }
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.sink.drain(drain);
    }
}

/// Writes one human-readable line per event to standard error, including body and context fields.
///
/// ```rust
/// use monotelemetry::TerminalSink;
/// monotelemetry::init("uploads", TerminalSink::new()).unwrap();
/// monotelemetry::event!("file.uploaded", size_bytes = 4096);
/// ```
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
    /// Uses color when standard error is a terminal and `NO_COLOR` is unset. Shows the component
    /// and code location by default.
    ///
    /// ```rust
    /// use monotelemetry::TerminalSink;
    /// let output = TerminalSink::new();
    /// monotelemetry::init("uploads", output).unwrap();
    /// ```
    pub fn new() -> Self {
        Self {
            color: io::stderr().is_terminal() && std::env::var_os("NO_COLOR").is_none(),
            show_source: false,
        }
    }

    /// Overrides automatic detection of terminal colors.
    ///
    /// ```rust
    /// let plain = monotelemetry::TerminalSink::new().color(false);
    /// ```
    pub const fn color(mut self, color: bool) -> Self {
        self.color = color;
        self
    }

    /// Includes all source fields, such as the configured service name, when enabled.
    ///
    /// ```rust
    /// let output = monotelemetry::TerminalSink::new().show_source(true);
    /// monotelemetry::init("uploads", output).unwrap();
    /// monotelemetry::event!("file.uploaded");
    /// ```
    pub const fn show_source(mut self, show: bool) -> Self {
        self.show_source = show;
        self
    }

    fn write_line(&self, line: &mut Vec<u8>, event: &Event) {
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
        write_label(line, event.name);
        for (key, value) in event.body.iter() {
            if key == "level" && skip_level {
                continue;
            }
            write_label(line, key);
            line.push(b'=');
            write_value(line, value.into());
        }
        for (key, value) in event.source.iter() {
            if self.show_source || matches!(key, "component" | "code_location") {
                write_label(line, key);
                line.push(b'=');
                write_value(line, value);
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
    fn emit(&self, event: Event) {
        with_buffer(|line| {
            self.write_line(line, &event);
            let _ = io::stderr().write_all(line);
        });
    }
}
