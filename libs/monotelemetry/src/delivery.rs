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

use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;

use crate::Event;
use crate::Scope;

type Delivery<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// A flush or shutdown operation. Sink wrappers pass the same operation to each inner sink.
///
/// ```rust
/// # use monotelemetry::{sink::Drain, Sink};
/// fn forward<'a>(outputs: &'a [Box<dyn Sink>], op: &mut Drain<'a>) {
///     for output in outputs {
///         output.drain(op);
///     }
/// }
/// ```
pub struct Drain<'a> {
    shutdown: bool,
    pending: Vec<((std::any::TypeId, usize), Delivery<'a>)>,
}

impl<'a> Drain<'a> {
    /// Registers work once for a shared writer. The task receives whether to close it.
    ///
    /// ```rust
    /// # use monotelemetry::sink::Drain;
    /// fn register<'a>(op: &mut Drain<'a>, writer: &'a std::sync::Mutex<Vec<u8>>) {
    ///     op.add(writer, |closing| async move {
    ///         if closing {
    ///             writer.lock().unwrap().clear();
    ///         }
    ///     });
    /// }
    /// ```
    pub fn add<T: 'static, F>(&mut self, key: &'a T, task: impl FnOnce(bool) -> F)
    where
        F: Future<Output = ()> + Send + 'a,
    {
        let id = (std::any::TypeId::of::<T>(), std::ptr::from_ref(key).addr());
        if !self.pending.iter().any(|(other, _)| *other == id) {
            self.pending.push((id, Box::pin(task(self.shutdown))));
        }
    }

    async fn run(sink: &'a (impl Sink + ?Sized), shutdown: bool) {
        let mut drain = Self {
            shutdown,
            pending: Vec::new(),
        };
        Scope::suppress(|| sink.drain(&mut drain));
        for (_, mut task) in drain.pending {
            poll_fn(|cx| Scope::suppress(|| task.as_mut().poll(cx))).await;
        }
    }
}

/// Receives owned events on the emitting thread. Keep this path short. Use a bounded queue for slow
/// I/O and isolate delivery failures from application code.
///
/// ```rust
/// use std::sync::mpsc::SyncSender;
///
/// use monotelemetry::Event;
/// use monotelemetry::Sink;
///
/// struct Output(SyncSender<Event>);
///
/// impl Sink for Output {
///     fn emit(&self, event: Event) {
///         if self.0.try_send(event).is_err() {
///             eprintln!("Event queue unavailable");
///         }
///     }
/// }
/// ```
pub trait Sink: Send + Sync + 'static {
    /// Checks a name before building the event. When all sinks decline it, `event!` skips
    /// evaluation of body fields. This check can run multiple times for one event.
    /// Keep it free of side effects. Use
    /// [`FilterSink::by_event`](crate::sink::FilterSink::by_event) for sampling or rate
    /// limiting.
    ///
    /// ```rust
    /// # use monotelemetry::Sink;
    /// fn accepts_uploads(output: &impl Sink) -> bool {
    ///     output.enabled("file.uploaded")
    /// }
    /// ```
    fn enabled(&self, _name: &str) -> bool {
        true
    }

    /// Delivers one event. When forwarding an event directly, check the destination’s name filter
    /// first.
    ///
    /// ```rust
    /// # use monotelemetry::{Sink, Event};
    /// fn forward(output: &impl Sink, event: Event) {
    ///     if output.enabled(&event.name) {
    ///         output.emit(event);
    ///     }
    /// }
    /// ```
    fn emit(&self, event: Event);

    /// Participates in flushing and shutdown. Synchronous sinks have nothing to drain by default.
    /// Wrappers should forward the operation.
    ///
    /// ```rust
    /// # use monotelemetry::{sink::Drain, Event, Sink};
    /// struct Uploads<S>(S);
    ///
    /// impl<S: Sink> Sink for Uploads<S> {
    ///     fn emit(&self, event: Event) {
    ///         if event.name == "file.uploaded" {
    ///             self.0.emit(event);
    ///         }
    ///     }
    ///
    ///     fn drain<'a>(&'a self, op: &mut Drain<'a>) {
    ///         self.0.drain(op);
    ///     }
    /// }
    /// ```
    fn drain<'a>(&'a self, _drain: &mut Drain<'a>) {}
}

/// Runs a single drain operation across a sink and all its children.
pub trait SinkExt: Sink {
    /// Waits for pending writes while keeping buffered sinks open. Completion does not guarantee
    /// delivery.
    ///
    /// ```rust
    /// # use monotelemetry::{Sink, sink::SinkExt};
    /// async fn checkpoint(output: &dyn Sink) {
    ///     output.flush().await;
    /// }
    /// ```
    fn flush(&self) -> Delivery<'_> {
        Box::pin(Drain::run(self, false))
    }

    /// Waits for pending writes and closes participating sinks, including shared clones. Finish
    /// producers first. A separate flush is unnecessary. Completion does not guarantee delivery.
    ///
    /// ```rust
    /// # use monotelemetry::{Sink, sink::SinkExt};
    /// async fn finish(output: &dyn Sink) {
    ///     output.shutdown().await;
    /// }
    /// ```
    fn shutdown(&self) -> Delivery<'_> {
        Box::pin(Drain::run(self, true))
    }
}

impl<T: Sink + ?Sized> SinkExt for T {}

macro_rules! forward_sink {
    ($pointer:ident) => {
        impl<S: Sink + ?Sized> Sink for $pointer<S> {
            fn enabled(&self, name: &str) -> bool {
                (**self).enabled(name)
            }

            fn emit(&self, event: Event) {
                (**self).emit(event);
            }

            fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
                (**self).drain(drain);
            }
        }
    };
}

forward_sink!(Arc);
forward_sink!(Box);

fn fan_out<'a>(sinks: impl IntoIterator<Item = &'a dyn Sink>, event: Event) {
    let mut last = None;
    for sink in sinks {
        if !sink.enabled(&event.name) {
            continue;
        }
        if let Some(previous) = last.replace(sink) {
            previous.emit(event.clone());
        }
    }
    if let Some(sink) = last {
        sink.emit(event);
    }
}

impl<A: Sink, B: Sink> Sink for (A, B) {
    fn enabled(&self, name: &str) -> bool {
        self.0.enabled(name) || self.1.enabled(name)
    }

    fn emit(&self, event: Event) {
        fan_out([&self.0 as &dyn Sink, &self.1], event);
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.0.drain(drain);
        self.1.drain(drain);
    }
}

impl Sink for Vec<Box<dyn Sink>> {
    fn enabled(&self, name: &str) -> bool {
        self.iter().any(|sink| sink.enabled(name))
    }

    fn emit(&self, event: Event) {
        fan_out(self.iter().map(Box::as_ref), event);
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        for sink in self {
            sink.drain(drain);
        }
    }
}
