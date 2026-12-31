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

//! Built-in outputs, event routing and buffered delivery.

use std::cell::Cell;
use std::io;
use std::io::IsTerminal as _;
use std::io::Write as _;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use jiff::Timestamp;

use crate::Event;
use crate::Scope;
use crate::Sink;
pub use crate::delivery::Drain;
use crate::diagnostic::warn;
use crate::propagation;

/// Skips events emitted during a synchronous callback. Use this around delivery code that could
/// itself emit events.
///
/// ```rust
/// # use monotelemetry::sink::suppress;
/// fn deliver(send: impl FnOnce() -> std::io::Result<()>) -> std::io::Result<()> {
///     suppress(send)
/// }
/// ```
pub fn suppress<R>(f: impl FnOnce() -> R) -> R {
    monotelemetry_core::__private::suppress(f)
}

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

/// Adds the incoming W3C trace ID to this output’s `context.trace_id` when both
/// `trace_id` and `span_id` are absent from the event context.
/// Other outputs keep the original event.
///
/// ```rust
/// # use monotelemetry::{Emitter, Sink, sink::TraceIdSink};
/// fn routes(local: impl Sink, remote: impl Sink) -> Emitter {
///     Emitter::builder()
///         .sink(local)
///         .sink(TraceIdSink::new(remote))
///         .build()
/// }
/// ```
#[derive(Clone, Debug)]
pub struct TraceIdSink<S>(S);

impl<S: Sink> TraceIdSink<S> {
    /// Wraps a sink. Without incoming Trace Context the event passes through unchanged.
    ///
    /// ```rust
    /// # use monotelemetry::{Sink, sink::TraceIdSink};
    /// fn with_trace(output: impl Sink) -> impl Sink {
    ///     TraceIdSink::new(output)
    /// }
    /// ```
    pub fn new(sink: S) -> Self {
        Self(sink)
    }
}

impl<S: Sink> Sink for TraceIdSink<S> {
    fn enabled(&self, name: &str) -> bool {
        self.0.enabled(name)
    }

    fn emit(&self, mut event: Event) {
        if !event.context.contains_key("span_id")
            && !event.context.contains_key("trace_id")
            && let Some(trace) = propagation::trace_context(&Scope::current())
        {
            event
                .context
                .insert("trace_id".into(), trace.trace_id().to_owned().into());
        }
        self.0.emit(event);
    }

    fn drains(&self) -> Vec<Drain> {
        self.0.drains()
    }
}

/// Routes accepted events to one output. Choose a name filter to avoid building unwanted events or
/// an event filter to inspect their fields.
///
/// ```rust
/// use monotelemetry::sink::FilterSink;
/// use monotelemetry::sink::TerminalSink;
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
    /// The predicate can run more than once. Keep it free of side effects and use
    /// [`FilterSink::by_event`] for sampling or rate limiting.
    ///
    /// ```rust
    /// use monotelemetry::sink::FilterSink;
    /// use monotelemetry::sink::TerminalSink;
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

    fn drains(&self) -> Vec<Drain> {
        self.sink.drains()
    }
}

impl<S: Sink, F: Fn(&Event) -> bool + Send + Sync + 'static> FilterSink<S, F, false> {
    /// Checks the complete event once per delivery to this filter. Sampling here
    /// still evaluates the fields of events that the predicate rejects.
    ///
    /// ```rust
    /// use monotelemetry::sink::FilterSink;
    /// use monotelemetry::sink::TerminalSink;
    /// let sink = FilterSink::by_event(TerminalSink::new(), |event| {
    ///     event
    ///         .body
    ///         .get("pages")
    ///         .and_then(|v| v.as_u64())
    ///         .unwrap_or(0)
    ///         > 10
    /// });
    /// monotelemetry::init("uploads", sink).unwrap();
    /// monotelemetry::event!("file.indexed", pages = 12);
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

    fn drains(&self) -> Vec<Drain> {
        self.sink.drains()
    }
}

/// Transforms an event for one output. Sibling outputs receive the original event.
///
/// ```rust
/// use monotelemetry::sink::MapSink;
/// use monotelemetry::sink::TerminalSink;
/// let sink = MapSink::new(TerminalSink::new(), |mut event| {
///     event.body.remove("path");
///     event.source.remove("code_location");
///     event.context.remove("user_id");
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
    /// use monotelemetry::sink::FilterSink;
    /// use monotelemetry::sink::MapSink;
    /// use monotelemetry::sink::TerminalSink;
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
        let event = (self.map)(event);
        if self.sink.enabled(&event.name) {
            self.sink.emit(event);
        }
    }

    fn drains(&self) -> Vec<Drain> {
        self.sink.drains()
    }
}

/// Writes one complete event per line as JSON. The default writer is standard output.
///
/// ```rust
/// use monotelemetry::sink::JsonSink;
/// monotelemetry::init("uploads", JsonSink::default()).unwrap();
/// monotelemetry::event!("file.uploaded", size_bytes = 4096);
/// ```
pub struct JsonSink<W = io::Stdout> {
    writer: Arc<Mutex<W>>,
    drain: Drain,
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
    /// use monotelemetry::sink::JsonSink;
    /// let sink = JsonSink::new(std::io::stdout());
    /// let app = monotelemetry::init("uploads", sink).unwrap();
    /// monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
    /// ```
    pub fn new(writer: W) -> Self {
        let writer = Arc::new(Mutex::new(writer));
        let flush = |writer: Arc<Mutex<W>>| async move {
            let mut writer = writer.lock().unwrap_or_else(PoisonError::into_inner);
            if let Err(error) = writer.flush() {
                warn(
                    "JsonSink",
                    "flush failed",
                    format_args!(" ({})", error.kind()),
                );
            }
        };
        let drain = Drain::new(writer.clone(), flush, flush);
        Self { writer, drain }
    }
}

impl<W: io::Write + Send + 'static> Sink for JsonSink<W> {
    fn emit(&self, event: Event) {
        with_buffer(|line| {
            if serde_json::to_writer(&mut *line, &event).is_err() {
                warn(
                    "JsonSink",
                    "dropped an event because JSON encoding failed",
                    "",
                );
                return;
            }
            line.push(b'\n');
            suppress(|| {
                let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
                if let Err(error) = writer.write_all(line) {
                    warn(
                        "JsonSink",
                        "write failed",
                        format_args!(" ({})", error.kind()),
                    );
                }
            });
        });
    }

    fn drains(&self) -> Vec<Drain> {
        vec![self.drain.clone()]
    }
}

/// Writes UTC time, event name, body and context fields to standard error.
///
/// ```rust
/// use monotelemetry::sink::TerminalSink;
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
    /// use monotelemetry::sink::TerminalSink;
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
    /// let plain = monotelemetry::sink::TerminalSink::new().color(false);
    /// ```
    pub const fn color(mut self, color: bool) -> Self {
        self.color = color;
        self
    }

    /// Includes all source fields, such as the service and code location, when enabled.
    ///
    /// ```rust
    /// let output = monotelemetry::sink::TerminalSink::new().show_source(true);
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
        let time = Timestamp::from_nanosecond(i128::from(event.time)).unwrap();
        let _ = write!(line, "{dim}{time:.3}{reset} {accent}");
        write_label(line, &event.name);
        line.extend_from_slice(reset.as_bytes());

        let source = self
            .show_source
            .then(|| event.source.iter())
            .into_iter()
            .flatten();
        let write_key = |line: &mut Vec<u8>, key: &str| {
            let _ = write!(line, " {dim}");
            write_label(line, key);
            line.push(b'=');
            line.extend_from_slice(reset.as_bytes());
        };
        for (key, value) in event.body.iter().chain(source) {
            write_key(line, key);
            let _ = serde_json::to_writer(&mut *line, value);
        }
        for (key, value) in event.context.iter() {
            write_key(line, key);
            let _ = serde_json::to_writer(&mut *line, value);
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
