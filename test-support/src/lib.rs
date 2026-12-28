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

//! Capture events in memory for integration tests using the SDK’s public API.

use std::sync::Arc;
use std::sync::Mutex;

use monotelemetry_core::Event;
use monotelemetry_core::Sink;

/// A sink whose clones share the same recorded events.
///
/// ```rust
/// use monotelemetry_core::Emitter;
/// use monotelemetry_core::Fields;
/// use monotelemetry_test::Recorder;
///
/// let output = Recorder::default();
/// let app = Emitter::builder().sink(output.clone()).build();
/// app.scope().emit("file.uploaded", Fields::default());
/// assert_eq!(output.take()[0].name, "file.uploaded");
/// ```
#[derive(Clone, Default)]
pub struct Recorder(Arc<Mutex<Vec<Event>>>);

impl Recorder {
    /// Returns the events in arrival order and clears the shared buffer.
    ///
    /// ```rust
    /// use monotelemetry_core::Emitter;
    /// use monotelemetry_core::Fields;
    /// use monotelemetry_test::Recorder;
    ///
    /// let output = Recorder::default();
    /// let app = Emitter::builder().sink(output.clone()).build();
    /// app.scope().emit("file.indexed", Fields::default());
    /// assert_eq!(output.take().len(), 1);
    /// assert!(output.take().is_empty());
    /// ```
    pub fn take(&self) -> Vec<Event> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

impl Sink for Recorder {
    fn emit(&self, event: Event) {
        self.0.lock().unwrap().push(event);
    }
}
