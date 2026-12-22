use std::cell::Cell;
use std::cell::RefCell;
use std::io;
use std::io::IsTerminal as _;
use std::io::Write as _;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use crate::Event;
use crate::Level;
use crate::OwnedEvent;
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
    fn emit(&self, event: &Event<'_>);
}

impl<S: Sink + ?Sized> Sink for Arc<S> {
    fn emit(&self, event: &Event<'_>) {
        (**self).emit(event);
    }
}

impl<S: Sink + ?Sized> Sink for Box<S> {
    fn emit(&self, event: &Event<'_>) {
        (**self).emit(event);
    }
}

impl<A: Sink, B: Sink> Sink for (A, B) {
    fn emit(&self, event: &Event<'_>) {
        self.0.emit(event);
        self.1.emit(event);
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
            let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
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
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub fn take(&self) -> Vec<OwnedEvent> {
        std::mem::take(&mut *self.events.lock().unwrap_or_else(PoisonError::into_inner))
    }

    pub fn clear(&self) {
        drop(self.take());
    }
}

impl Sink for MemorySink {
    fn emit(&self, event: &Event<'_>) {
        let event = event.to_owned();
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(event);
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
        let (label, color) = match event.level {
            None => ("EVENT", 36),
            Some(Level::Error) => ("ERROR", 31),
            Some(Level::Warn) => ("WARN", 33),
            Some(Level::Info) => ("INFO", 32),
            Some(Level::Debug) => ("DEBUG", 35),
        };
        with_buffer(|line| {
            let _ = write!(line, "{} ", event.ts);
            if self.color {
                let _ = write!(line, "\x1b[{color}m{label:5}\x1b[0m");
            } else {
                let _ = write!(line, "{label:5}");
            }
            write_label(line, event.name);
            if self.show_resource {
                for (key, value) in event.resource.iter() {
                    write_label(line, key);
                    let _ = write!(line, "={value:?}");
                }
            }
            for (key, value) in event.context.iter() {
                write_label(line, key);
                let _ = write!(line, "={value:?}");
            }
            for (key, value) in event.body.unique() {
                write_label(line, key);
                line.push(b'=');
                json::write_value(line, value);
            }
            line.push(b'\n');
            let _ = io::stderr().write_all(line);
        });
    }
}
