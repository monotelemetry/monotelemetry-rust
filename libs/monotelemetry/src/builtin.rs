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
use std::sync::Mutex;
use std::sync::PoisonError;

use monotelemetry_core::__private::Route;
use monotelemetry_core::__private::warn;
use monotelemetry_core::__private::warn_with_detail;

use crate::Drain;
use crate::Event;
use crate::Scope;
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
        if (self.accepts)(&event.name) {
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
    ///         event.name = "file.uploaded".into();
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
        if self.sink.select(&event.name, route) {
            self.sink.deliver(event, route);
        }
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.sink.drain(drain);
    }
}

/// Writes one complete event per line as JSON. The default writer is standard output.
///
/// ```rust
/// use monotelemetry::JsonSink;
/// monotelemetry::init("uploads", JsonSink::default()).unwrap();
/// monotelemetry::event!("file.uploaded", size_bytes = 4096);
/// ```
pub struct JsonSink<W = io::Stdout> {
    writer: Mutex<W>,
}

impl Default for JsonSink {
    fn default() -> Self {
        Self::new(io::stdout())
    }
}

impl<W: io::Write + Send + 'static> JsonSink<W> {
    /// Takes ownership of the writer. Writes are synchronous. Flushing or shutting down
    /// the emitter flushes the writer, which is dropped with the sink.
    ///
    /// ```rust
    /// use monotelemetry::JsonSink;
    /// let sink = JsonSink::new(std::io::stdout());
    /// let app = monotelemetry::init("uploads", sink).unwrap();
    /// monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
    /// ```
    pub fn new(writer: W) -> Self {
        Self {
            writer: Mutex::new(writer),
        }
    }
}

impl<W: io::Write + Send + 'static> Sink for JsonSink<W> {
    fn emit(&self, event: Event) {
        with_buffer(|line| {
            if serde_json::to_writer(&mut *line, &event).is_err() {
                warn("JsonSink", "dropped an event because JSON encoding failed");
                return;
            }
            line.push(b'\n');
            Scope::suppress(|| {
                let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
                if let Err(error) = writer.write_all(line) {
                    warn_with_detail(
                        "JsonSink",
                        "write failed",
                        format_args!(" ({})", error.kind()),
                    );
                }
            });
        });
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        drain.add(self, |_| async {
            let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
            if let Err(error) = writer.flush() {
                warn_with_detail(
                    "JsonSink",
                    "flush failed",
                    format_args!(" ({})", error.kind()),
                );
            }
        });
    }
}

/// Writes UTC time, event name, body and context fields to standard error.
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
    /// Hides source fields. Uses color on terminals unless `NO_COLOR` is set.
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

    /// Includes all source fields, such as the service and code location, when enabled.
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
        let (dim, accent, reset) = if self.color {
            ("\x1b[2m", "\x1b[1;32m", "\x1b[0m")
        } else {
            ("", "", "")
        };
        let _ = write!(line, "{dim}{:.3}{reset} {accent}", event.time);
        write_label(line, &event.name);
        line.extend_from_slice(reset.as_bytes());

        let write_key = |line: &mut Vec<u8>, name: &str| {
            let _ = write!(line, " {dim}");
            write_label(line, name);
            line.push(b'=');
            line.extend_from_slice(reset.as_bytes());
        };
        for (key, value) in event.body.iter() {
            write_key(line, key);
            let _ = serde_json::to_writer(&mut *line, value);
        }
        if self.show_source {
            for (key, value) in event.source.configured_fields() {
                write_key(line, key);
                let _ = serde_json::to_writer(&mut *line, value);
            }
            for (key, value) in event.source.callsite() {
                write_key(line, key);
                let _ = serde_json::to_writer(&mut *line, value.as_ref());
            }
        }
        for (key, value) in event.context.iter() {
            write_key(line, key);
            let _ = write!(line, "{value:?}");
        }
        line.push(b'\n');
    }
}

fn write_label(line: &mut Vec<u8>, label: &str) {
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
