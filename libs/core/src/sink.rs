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

use std::fmt::Display;
use std::future::poll_fn;
use std::io;
use std::io::Write as _;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

use smallvec::SmallVec;

use crate::Event;
use crate::Scope;

#[doc(hidden)]
pub fn warn(sink: &str, message: impl Display) {
    warn_with_detail(sink, message, "");
}

#[doc(hidden)]
pub fn warn_with_detail(sink: &str, message: impl Display, detail: impl Display) {
    static RECENT: Mutex<Vec<(String, Instant)>> = Mutex::new(Vec::new());
    let line = format!("MonoTelemetry: {sink} {message}");
    let Ok(mut recent) = RECENT.lock() else {
        return;
    };
    recent.retain(|(_, at)| at.elapsed().as_secs() < 60);
    if recent.iter().any(|(text, _)| *text == line) {
        return;
    }
    if recent.len() >= 64 {
        recent.remove(0);
    }
    recent.push((line.clone(), Instant::now()));
    drop(recent);
    let _ = writeln!(io::stderr().lock(), "{line}{detail}");
}

#[derive(Default)]
#[doc(hidden)]
pub struct Route(SmallVec<[usize; 4]>);

impl Route {
    fn select(&mut self, sinks: &[impl Deref<Target = dyn Sink>], name: &str) -> bool {
        for (index, sink) in sinks.iter().enumerate() {
            if sink.select(name, self) {
                self.0.push(index);
                return true;
            }
        }
        false
    }

    fn deliver(&mut self, sinks: &[impl Deref<Target = dyn Sink>], event: Event) {
        let Some(mut index) = self.0.pop() else {
            return;
        };
        for next in index + 1..sinks.len() {
            let mut route = Self::default();
            if sinks[next].select(&event.name, &mut route) {
                sinks[index].deliver(event.clone(), self);
                *self = route;
                index = next;
            }
        }
        sinks[index].deliver(event, self);
    }
}

type Delivery<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// A flush or shutdown operation. Sink wrappers pass the same operation to each inner sink.
///
/// ```rust
/// # use monotelemetry_core::{Drain, Sink};
/// fn forward<'a>(outputs: &'a [Box<dyn Sink>], op: &mut Drain<'a>) {
///     for output in outputs {
///         output.drain(op);
///     }
/// }
/// ```
pub struct Drain<'a> {
    shutdown: bool,
    pending: Vec<(usize, Delivery<'a>)>,
}

impl<'a> Drain<'a> {
    #[doc(hidden)]
    pub fn add<T, F>(&mut self, key: &'a T, task: impl FnOnce(bool) -> F)
    where
        F: Future<Output = ()> + Send + 'a,
    {
        let id = std::ptr::from_ref(key).addr();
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
/// use monotelemetry_core::Event;
/// use monotelemetry_core::Sink;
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
    /// evaluation of body fields. The default accepts all names.
    ///
    /// ```rust
    /// # use monotelemetry_core::Sink;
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
    /// # use monotelemetry_core::{Sink, Event};
    /// fn forward(output: &impl Sink, event: Event) {
    ///     if output.enabled(&event.name) {
    ///         output.emit(event);
    ///     }
    /// }
    /// ```
    fn emit(&self, event: Event);

    #[doc(hidden)]
    fn select(&self, name: &str, _route: &mut Route) -> bool {
        self.enabled(name)
    }

    #[doc(hidden)]
    fn deliver(&self, event: Event, _route: &mut Route) {
        self.emit(event);
    }

    /// Participates in flushing and shutdown. Synchronous sinks have nothing to drain by default.
    /// Wrappers should forward the operation.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Drain, Event, Sink};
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
    /// # use monotelemetry_core::Sink;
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
    /// # use monotelemetry_core::Sink;
    /// async fn finish(output: &dyn Sink) {
    ///     output.shutdown().await;
    /// }
    /// ```
    fn shutdown(&self) -> Delivery<'_> {
        Box::pin(Drain::run(self, true))
    }
}

/// Adds the incoming W3C trace ID to this output’s `context.trace_id` when both
/// `trace_id` and `span_id` are absent from the event context.
/// Other outputs keep the original event.
///
/// ```rust
/// # use monotelemetry_core::{Sink, TraceIdSink};
/// fn routes(local: impl Sink, remote: impl Sink) -> impl Sink {
///     (local, TraceIdSink::new(remote))
/// }
/// ```
#[derive(Clone, Debug)]
pub struct TraceIdSink<S>(S);

impl<S: Sink> TraceIdSink<S> {
    /// Wraps a sink. Without incoming Trace Context the event passes through unchanged.
    ///
    /// ```rust
    /// # use monotelemetry_core::{Sink, TraceIdSink};
    /// fn with_trace(output: impl Sink) -> impl Sink {
    ///     TraceIdSink::new(output)
    /// }
    /// ```
    pub fn new(sink: S) -> Self {
        Self(sink)
    }

    fn enrich(event: &mut Event) {
        if event.context.get("span_id").is_none()
            && event.context.get("trace_id").is_none()
            && let Some(trace) = Scope::current().trace_context()
        {
            event.context = std::mem::take(&mut event.context).with("trace_id", trace.trace_id());
        }
    }
}

impl<S: Sink> Sink for TraceIdSink<S> {
    fn enabled(&self, name: &str) -> bool {
        self.0.enabled(name)
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        self.0.select(name, route)
    }

    fn emit(&self, mut event: Event) {
        Self::enrich(&mut event);
        self.0.emit(event);
    }

    fn deliver(&self, mut event: Event, route: &mut Route) {
        Self::enrich(&mut event);
        self.0.deliver(event, route);
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.0.drain(drain);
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

            fn select(&self, name: &str, route: &mut Route) -> bool {
                (**self).select(name, route)
            }

            fn deliver(&self, event: Event, route: &mut Route) {
                (**self).deliver(event, route);
            }

            fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
                (**self).drain(drain);
            }
        }
    };
}

forward_sink!(Arc);
forward_sink!(Box);

impl<A: Sink, B: Sink> Sink for (A, B) {
    fn enabled(&self, name: &str) -> bool {
        self.0.enabled(name) || self.1.enabled(name)
    }

    fn emit(&self, event: Event) {
        let mut route = Route::default();
        if self.select(&event.name, &mut route) {
            self.deliver(event, &mut route);
        }
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        route.select(&[&self.0 as &dyn Sink, &self.1], name)
    }

    fn deliver(&self, event: Event, route: &mut Route) {
        route.deliver(&[&self.0 as &dyn Sink, &self.1], event);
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
        let mut route = Route::default();
        if self.select(&event.name, &mut route) {
            self.deliver(event, &mut route);
        }
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        route.select(self, name)
    }

    fn deliver(&self, event: Event, route: &mut Route) {
        route.deliver(self, event);
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        for sink in self {
            sink.drain(drain);
        }
    }
}
