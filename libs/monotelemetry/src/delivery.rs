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

use std::sync::Arc;

use crate::Event;

/// Receives owned events on the emitting thread. Keep this path short. Use a bounded queue for slow
/// I/O and isolate delivery failures from application code.
///
/// ```rust
/// use std::sync::mpsc::SyncSender;
/// use std::sync::mpsc::TrySendError;
///
/// use monotelemetry::Event;
/// use monotelemetry::Sink;
///
/// struct Output(SyncSender<Event>);
///
/// impl Sink for Output {
///     fn emit(&self, event: Event) {
///         let reason = match self.0.try_send(event) {
///             Ok(()) => return,
///             Err(TrySendError::Full(_)) => "queue full",
///             Err(TrySendError::Disconnected(_)) => "queue closed",
///         };
///         monotelemetry::diagnostic("Output", reason, "dropped one event");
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
    ///     if output.enabled(event.name) {
    ///         output.emit(event);
    ///     }
    /// }
    /// ```
    fn emit(&self, event: Event);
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
            if !sink.enabled(event.name) {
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
}
