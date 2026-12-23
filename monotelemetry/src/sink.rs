use std::cell::Cell;
use std::cell::RefCell;
use std::io;
use std::io::IsTerminal as _;
use std::io::Write as _;
use std::sync::Arc;
use std::sync::Mutex;

use crate::Event;
use crate::OwnedEvent;
use crate::Value;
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

pub trait Sink: Send + Sync + 'static {
    fn enabled(&self, _name: &str) -> bool {
        true
    }

    fn emit(&self, event: &Event<'_>);

    fn filter_name<F>(self, accepts: F) -> NameFiltered<Self, F>
    where
        Self: Sized,
        F: Fn(&str) -> bool + Send + Sync + 'static,
    {
        NameFiltered {
            sink: self,
            accepts,
        }
    }

    fn filter<F>(self, accepts: F) -> Filtered<Self, F>
    where
        Self: Sized,
        F: Fn(&Event<'_>) -> bool + Send + Sync + 'static,
    {
        Filtered {
            sink: self,
            accepts,
        }
    }

    fn sample(self, probability: f64) -> Sampled<Self>
    where
        Self: Sized,
    {
        assert!(
            (0.0..=1.0).contains(&probability),
            "sampling probability must be between 0 and 1"
        );
        Sampled {
            sink: self,
            probability,
        }
    }
}

impl<S: Sink + ?Sized> Sink for Arc<S> {
    fn enabled(&self, name: &str) -> bool {
        (**self).enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        (**self).emit(event);
    }
}

impl<S: Sink + ?Sized> Sink for Box<S> {
    fn enabled(&self, name: &str) -> bool {
        (**self).enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        (**self).emit(event);
    }
}

impl<A: Sink, B: Sink> Sink for (A, B) {
    fn enabled(&self, name: &str) -> bool {
        self.0.enabled(name) || self.1.enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        if self.0.enabled(event.name) {
            self.0.emit(event);
        }
        if self.1.enabled(event.name) {
            self.1.emit(event);
        }
    }
}

#[derive(Clone)]
pub struct NameFiltered<S, F> {
    sink: S,
    accepts: F,
}

impl<S: Sink, F: Fn(&str) -> bool + Send + Sync + 'static> Sink for NameFiltered<S, F> {
    fn enabled(&self, name: &str) -> bool {
        (self.accepts)(name) && self.sink.enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        if (self.accepts)(event.name) {
            self.sink.emit(event);
        }
    }
}

#[derive(Clone)]
pub struct Filtered<S, F> {
    sink: S,
    accepts: F,
}

impl<S: Sink, F: Fn(&Event<'_>) -> bool + Send + Sync + 'static> Sink for Filtered<S, F> {
    fn enabled(&self, name: &str) -> bool {
        self.sink.enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        if (self.accepts)(event) {
            self.sink.emit(event);
        }
    }
}

#[derive(Clone)]
pub struct Sampled<S> {
    sink: S,
    probability: f64,
}

impl<S: Sink> Sink for Sampled<S> {
    fn enabled(&self, name: &str) -> bool {
        self.probability > 0.0 && self.sink.enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        if self.probability == 1.0 || fastrand::f64() < self.probability {
            self.sink.emit(event);
        }
    }
}

pub struct JsonSink<W> {
    writer: Mutex<W>,
}

impl<W: io::Write + Send + 'static> JsonSink<W> {
    pub const fn new(writer: W) -> Self {
        Self {
            writer: Mutex::new(writer),
        }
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
        let Ok(Some(_guard)) = ACTIVE_WRITERS.try_with(|writers| {
            let id = std::ptr::from_ref(self).cast();
            let mut writers = writers.borrow_mut();
            if writers.contains(&id) {
                return None;
            }
            writers.push(id);
            Some(Writing)
        }) else {
            return;
        };
        with_buffer(|bytes| {
            if json::write_event(bytes, event).is_err() {
                return;
            }
            let mut writer = self.writer.lock().unwrap();
            let _ = writer.write_all(bytes);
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
    color: bool,
    show_resource: bool,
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
            show_resource: false,
        }
    }

    pub const fn color(mut self, color: bool) -> Self {
        self.color = color;
        self
    }

    pub const fn show_resource(mut self, show: bool) -> Self {
        self.show_resource = show;
        self
    }

    fn write_line(&self, line: &mut Vec<u8>, event: &Event<'_>) {
        let mut captured = None;
        let text = match event.body.get("level") {
            Some(Value::Str(text)) => Some(text),
            Some(
                value @ (Value::Fmt(_) | Value::Display(_) | Value::Debug(_) | Value::Serde(_)),
            ) => captured.insert(value.to_owned_value()).as_str(),
            _ => None,
        };
        let severity = match text {
            Some("error") => Some(("ERROR", 31)),
            Some("warn") => Some(("WARN", 33)),
            Some("info") => Some(("INFO", 32)),
            Some("debug") => Some(("DEBUG", 35)),
            Some("trace") => Some(("TRACE", 90)),
            _ => None,
        };
        let (label, color) = severity.unwrap_or(("EVENT", 36));
        let _ = write!(line, "{} ", event.time);
        if self.color {
            let _ = write!(line, "\x1b[{color}m{label:5}\x1b[0m");
        } else {
            let _ = write!(line, "{label:5}");
        }
        write_label(line, event.name);
        for (key, value) in event.resource.iter() {
            if self.show_resource || matches!(key, "source" | "location") {
                write_label(line, key);
                let _ = write!(line, "={value:?}");
            }
        }
        for (key, value) in event.context.iter() {
            write_label(line, key);
            let _ = write!(line, "={value:?}");
        }
        for (key, mut value) in event.body.unique() {
            if key == "level" {
                if severity.is_some() {
                    continue;
                }
                if let Some(captured) = &captured {
                    value = captured.into();
                }
            }
            write_label(line, key);
            line.push(b'=');
            json::write_value(line, value);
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
