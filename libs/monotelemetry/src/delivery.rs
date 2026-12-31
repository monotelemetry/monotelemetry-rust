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
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use futures_util::future::FutureExt;
use futures_util::future::Shared;

use crate::Event;
use crate::sink::suppress;

type Delivery = Pin<Box<dyn Future<Output = ()> + Send>>;

struct Writer {
    owners: AtomicUsize,
    run: Box<dyn Fn(bool) -> Delivery + Send + Sync>,
}

/// A buffered writer shared by one or more sinks. Clone the same handle for every
/// path to that writer. An emitter visits each handle once per flush or shutdown.
#[derive(Clone)]
pub struct Drain(Arc<Writer>);

impl Drain {
    /// Creates one handle per writer. Only the last emitter calls `shutdown`, which
    /// must finish pending writes and stop the writer. Other emitters call `flush`
    /// on shutdown, leaving the writer open.
    ///
    /// ```rust
    /// use std::sync::Arc;
    ///
    /// use monotelemetry::sink::Drain;
    ///
    /// # struct Writer;
    /// # impl Writer {
    /// #     async fn flush(&self) {}
    /// #     async fn shutdown(&self) {}
    /// # }
    /// fn drain(writer: Arc<Writer>) -> Drain {
    ///     Drain::new(
    ///         writer,
    ///         |w| async move { w.flush().await },
    ///         |w| async move { w.shutdown().await },
    ///     )
    /// }
    /// ```
    pub fn new<T, F, S>(
        writer: Arc<T>,
        flush: impl Fn(Arc<T>) -> F + Send + Sync + 'static,
        shutdown: impl Fn(Arc<T>) -> S + Send + Sync + 'static,
    ) -> Self
    where
        T: Send + Sync + 'static,
        F: Future<Output = ()> + Send + 'static,
        S: Future<Output = ()> + Send + 'static,
    {
        Self(Arc::new(Writer {
            owners: AtomicUsize::new(0),
            run: Box::new(move |closing| {
                if closing {
                    Box::pin(shutdown(writer.clone()))
                } else {
                    Box::pin(flush(writer.clone()))
                }
            }),
        }))
    }
}

pub struct Registration {
    writer: Arc<Writer>,
    shutdown: OnceLock<Shared<Delivery>>,
}

impl Registration {
    pub fn collect(sink: &dyn Sink) -> Vec<Self> {
        let mut writers: Vec<Self> = vec![];
        suppress(|| {
            for drain in sink.drains() {
                if writers
                    .iter()
                    .any(|other| Arc::ptr_eq(&other.writer, &drain.0))
                {
                    continue;
                }
                drain.0.owners.fetch_add(1, Ordering::Relaxed);
                writers.push(Self {
                    writer: drain.0,
                    shutdown: OnceLock::new(),
                });
            }
        });
        writers
    }

    pub async fn run(&self, shutdown: bool) {
        if shutdown {
            let mut task = self
                .shutdown
                .get_or_init(|| {
                    let writer = self.writer.clone();
                    let last = writer.owners.fetch_sub(1, Ordering::AcqRel) == 1;
                    async move { (writer.run)(last).await }.boxed().shared()
                })
                .clone();
            poll_fn(|cx| suppress(|| Pin::new(&mut task).poll(cx))).await;
            return;
        }
        let mut task = suppress(|| (self.writer.run)(false));
        poll_fn(|cx| suppress(|| task.as_mut().poll(cx))).await
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        if self.shutdown.get().is_none() {
            self.writer.owners.fetch_sub(1, Ordering::AcqRel);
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

    /// Returns handles to the buffered writers used by this sink at emitter setup.
    /// Wrappers return their children's handles. Unbuffered sinks can use the default.
    ///
    /// ```rust
    /// use monotelemetry::Event;
    /// use monotelemetry::Sink;
    /// use monotelemetry::sink::Drain;
    ///
    /// struct Output(Drain);
    /// impl Sink for Output {
    ///     # fn emit(&self, event: Event) {}
    ///     fn drains(&self) -> Vec<Drain> {
    ///         vec![self.0.clone()]
    ///     }
    /// }
    /// ```
    fn drains(&self) -> Vec<Drain> {
        Vec::new()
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

            fn drains(&self) -> Vec<Drain> {
                (**self).drains()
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

    fn drains(&self) -> Vec<Drain> {
        self.iter().flat_map(|s| s.drains()).collect()
    }
}
