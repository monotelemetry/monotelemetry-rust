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
use std::cell::RefCell;
use std::io;
use std::io::IsTerminal as _;
use std::io::Write as _;
use std::sync::Arc;
use std::sync::Mutex;

use crate::__private::Drain;
use crate::__private::Origin;
use crate::__private::Route;
use crate::__private::origin;
use crate::Event;
use crate::OwnedEvent;
use crate::Sink;
use crate::json;

thread_local! {
    static SCRATCH: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
    static ACTIVE_WRITERS: RefCell<Vec<*const ()>> = const { RefCell::new(Vec::new()) };
}

fn with_buffer(write: impl FnOnce(&mut Vec<u8>)) {
    let mut bytes = SCRATCH.try_with(Cell::take).unwrap_or_default();
    bytes.clear();
    write(&mut bytes);
    if bytes.capacity() <= 16 * 1024 {
        let _ = SCRATCH.try_with(|slot| slot.set(bytes));
    }
}

struct Writing;

impl Drop for Writing {
    fn drop(&mut self) {
        let _ = ACTIVE_WRITERS.try_with(|writers| writers.borrow_mut().pop());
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
        if self.select(event.name, &mut route) {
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
pub struct NameFilterSink<S, F> {
    sink: S,
    accepts: F,
}

impl<S: Sink, F: Fn(&str) -> bool + Send + Sync + 'static> NameFilterSink<S, F> {
    pub fn new(sink: S, accepts: F) -> Self {
        Self { sink, accepts }
    }
}

impl<S: Sink, F: Fn(&str) -> bool + Send + Sync + 'static> Sink for NameFilterSink<S, F> {
    fn enabled(&self, name: &str) -> bool {
        (self.accepts)(name) && self.sink.enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        if (self.accepts)(event.name) {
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

#[derive(Clone)]
pub struct FilterSink<S, F> {
    sink: S,
    accepts: F,
}

impl<S: Sink, F: Fn(&Event<'_>) -> bool + Send + Sync + 'static> FilterSink<S, F> {
    pub fn new(sink: S, accepts: F) -> Self {
        Self { sink, accepts }
    }
}

impl<S: Sink, F: Fn(&Event<'_>) -> bool + Send + Sync + 'static> Sink for FilterSink<S, F> {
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

#[derive(Debug, Default)]
struct WriteFailure(Mutex<Option<io::Error>>);

impl WriteFailure {
    fn record(&self, result: io::Result<()>) {
        if let Err(error) = result {
            self.0.lock().unwrap().get_or_insert(error);
        }
    }

    fn take(&self) -> io::Result<()> {
        match self.0.lock().unwrap().take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

pub struct FnSink<F> {
    write: F,
    failure: WriteFailure,
}

impl<F: Fn(&Event<'_>) -> io::Result<()> + Send + Sync + 'static> FnSink<F> {
    pub fn new(write: F) -> Self {
        Self {
            write,
            failure: WriteFailure::default(),
        }
    }
}

impl<F: Fn(&Event<'_>) -> io::Result<()> + Send + Sync + 'static> Sink for FnSink<F> {
    fn emit(&self, event: &Event<'_>) {
        self.failure.record((self.write)(event));
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        drain.add(self, |_| Box::pin(async { self.failure.take() }));
    }
}

pub struct JsonSink<W> {
    failure: WriteFailure,
    writer: Mutex<W>,
}

impl<W: io::Write + Send + 'static> JsonSink<W> {
    pub const fn new(writer: W) -> Self {
        Self {
            failure: WriteFailure(Mutex::new(None)),
            writer: Mutex::new(writer),
        }
    }

    fn enter(&self) -> Option<Writing> {
        ACTIVE_WRITERS
            .try_with(|writers| {
                let id = std::ptr::from_ref(self).cast();
                let mut writers = writers.borrow_mut();
                if writers.contains(&id) {
                    return None;
                }
                writers.push(id);
                Some(Writing)
            })
            .ok()?
    }
}

impl JsonSink<io::Stdout> {
    pub fn stdout() -> Self {
        Self::new(io::stdout())
    }
}

impl JsonSink<io::Stderr> {
    pub fn stderr() -> Self {
        Self::new(io::stderr())
    }
}

impl<W: io::Write + Send + 'static> Sink for JsonSink<W> {
    fn emit(&self, event: &Event<'_>) {
        let Some(_guard) = self.enter() else {
            return;
        };
        with_buffer(|bytes| {
            if json::write_event(bytes, event).is_err() {
                self.failure.record(Err(io::ErrorKind::InvalidData.into()));
                return;
            }
            let mut writer = self.writer.lock().unwrap();
            self.failure.record(writer.write_all(bytes));
        });
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        drain.add(self, |_| {
            Box::pin(async {
                let Some(_guard) = self.enter() else {
                    return Err(io::ErrorKind::WouldBlock.into());
                };
                let mut writer = self.writer.lock().unwrap();
                self.failure.take().and(writer.flush())
            })
        });
    }
}

#[derive(Clone, Default)]
pub struct MemorySink {
    events: Arc<Mutex<Vec<OwnedEvent>>>,
}

impl MemorySink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> Vec<OwnedEvent> {
        self.events.lock().unwrap().clone()
    }

    pub fn take(&self) -> Vec<OwnedEvent> {
        std::mem::take(&mut *self.events.lock().unwrap())
    }

    pub fn clear(&self) {
        drop(self.take());
    }
}

impl Sink for MemorySink {
    fn emit(&self, event: &Event<'_>) {
        let event = event.to_owned();
        self.events.lock().unwrap().push(event);
    }
}

#[derive(Debug, Clone)]
pub struct TerminalSink {
    failure: Arc<WriteFailure>,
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
            failure: Arc::default(),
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
        let level = match origin() {
            Origin::Log { level, .. } => Some(level),
            Origin::Event => None,
        };
        let label = level.unwrap_or("EVENT");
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
        for (key, value) in event.body.unique() {
            if key == "level" && level.is_some() {
                continue;
            }
            write_label(line, key);
            line.push(b'=');
            json::write_value(line, value);
        }
        for (key, value) in event.source.unique() {
            if self.show_source || matches!(key, "component" | "location") {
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
            self.failure.record(io::stderr().write_all(line));
        });
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        drain.add(self.failure.as_ref(), |_| {
            Box::pin(async { self.failure.take() })
        });
    }
}
