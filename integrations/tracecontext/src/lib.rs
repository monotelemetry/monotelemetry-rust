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

#![deny(missing_docs)]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

use monotelemetry::Event;
use monotelemetry::Scope;
use monotelemetry::Sink;
use tracecontext::TraceContext;

/// Adds the incoming W3C trace ID to this output’s `context.trace_id` when both
/// `trace_id` and `span_id` are absent from the event context.
/// Span summaries and other outputs keep the original event.
///
/// ```rust
/// # use monotelemetry::{Emitter, Sink};
/// # use monotelemetry_tracecontext::TraceIdSink;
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
    /// # use monotelemetry::Sink;
    /// # use monotelemetry_tracecontext::TraceIdSink;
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
        if event.name == "span"
            && event
                .body
                .get("span_name")
                .is_some_and(|v| v.as_str().is_some())
            && event.body.get("kind").is_some_and(|v| v.as_str().is_some())
        {
            return self.0.emit(event);
        }
        if !event.context.contains_key("span_id")
            && !event.context.contains_key("trace_id")
            && let Some(trace) = TraceContext::from_scope(&Scope::current())
        {
            event
                .context
                .insert("trace_id", trace.trace_id().to_owned());
        }
        self.0.emit(event);
    }
}
