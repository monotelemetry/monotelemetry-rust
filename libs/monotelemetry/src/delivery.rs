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
use std::sync::Weak;

use crate::Event;
use crate::Scope;

type Delivery<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

pub enum Operation {
    Register,
    Flush,
    Release,
    Shutdown,
}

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
    operation: Operation,
    writers: Vec<Weak<()>>,
    pending: Vec<((std::any::TypeId, usize), Delivery<'a>)>,
}

impl<'a> Drain<'a> {
    /// Runs one task per writer per operation. The task receives whether to close the writer.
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
        if matches!(self.operation, Operation::Register) {
            return;
        }
        let id = (std::any::TypeId::of::<T>(), std::ptr::from_ref(key).addr());
        if !self.pending.iter().any(|(other, _)| *other == id) {
            let shutdown = matches!(self.operation, Operation::Release | Operation::Shutdown);
            self.pending.push((id, Box::pin(task(shutdown))));
        }
    }

    /// Registers a shared writer. Keep one token in the writer, shared by all its sink handles.
    /// Only the last emitter requests closure. Direct sink shutdown always requests closure.
    ///
    /// ```rust
    /// # use monotelemetry::sink::Drain;
    /// # use std::sync::Arc;
    /// fn register<'a>(op: &mut Drain<'a>, token: &'a Arc<()>) {
    ///     op.add_shared(token, |closing| async move {
    ///         if closing {
    ///             println!("closing writer");
    ///         }
    ///     });
    /// }
    /// ```
    pub fn add_shared<F>(&mut self, token: &'a Arc<()>, task: impl FnOnce(bool) -> F)
    where
        F: Future<Output = ()> + Send + 'a,
    {
        if matches!(self.operation, Operation::Register) {
            let writer = Arc::downgrade(token);
            if !self
                .writers
                .iter()
                .any(|other| Weak::ptr_eq(&writer, other))
            {
                self.writers.push(writer);
            }
            return;
        }
        let release = matches!(self.operation, Operation::Release);
        self.add(token.as_ref(), |shutdown| {
            task(shutdown && (!release || Arc::weak_count(token) == 0))
        });
    }

    pub(crate) fn writers(sink: &'a dyn Sink) -> Vec<Weak<()>> {
        Self::collect(sink, Operation::Register).writers
    }

    fn collect(sink: &'a (impl Sink + ?Sized), operation: Operation) -> Self {
        let mut drain = Self {
            operation,
            writers: Vec::new(),
            pending: Vec::new(),
        };
        Scope::suppress(|| sink.drain(&mut drain));
        drain
    }

    pub(crate) async fn run(sink: &'a (impl Sink + ?Sized), operation: Operation) {
        let drain = Self::collect(sink, operation);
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

    /// Registers writers at emitter construction and on each flush and shutdown. Wrappers should
    /// forward the operation. Perform I/O only in the registered task.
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

    /// Waits for pending writes while keeping buffered sinks open. Completion does not guarantee
    /// delivery.
    ///
    /// ```rust
    /// # use monotelemetry::Sink;
    /// async fn checkpoint(output: &dyn Sink) {
    ///     output.flush().await;
    /// }
    /// ```
    fn flush(&self) -> Delivery<'_> {
        Box::pin(Drain::run(self, Operation::Flush))
    }

    /// Waits for pending writes and closes participating sinks, including shared clones. Finish
    /// producers first. A separate flush is unnecessary. Completion does not guarantee delivery.
    ///
    /// ```rust
    /// # use monotelemetry::Sink;
    /// async fn finish(output: &dyn Sink) {
    ///     output.shutdown().await;
    /// }
    /// ```
    fn shutdown(&self) -> Delivery<'_> {
        Box::pin(Drain::run(self, Operation::Shutdown))
    }
}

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

impl Sink for Vec<Box<dyn Sink>> {
    fn enabled(&self, name: &str) -> bool {
        self.iter().any(|sink| sink.enabled(name))
    }

    fn emit(&self, event: Event) {
        let mut last = None;
        for sink in self {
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

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        for sink in self {
            sink.drain(drain);
        }
    }
}
