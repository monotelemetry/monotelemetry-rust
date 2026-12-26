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

#![forbid(unsafe_code)]

pub use monotelemetry_core::Context;
pub use monotelemetry_core::Emitter;
pub use monotelemetry_core::EmitterBuilder;
pub use monotelemetry_core::Event;
pub use monotelemetry_core::Fields;
pub use monotelemetry_core::OwnedEvent;
pub use monotelemetry_core::PendingEvent;
pub use monotelemetry_core::Scope;
pub use monotelemetry_core::ScopeGuard;
pub use monotelemetry_core::Scoped;
pub use monotelemetry_core::ScopedExt;
pub use monotelemetry_core::SetGlobalEmitterError;
pub use monotelemetry_core::Sink;
pub use monotelemetry_core::Timestamp;
pub use monotelemetry_core::Value;
pub use monotelemetry_core::ValueVisitor;
pub use monotelemetry_core::debug;
pub use monotelemetry_core::display;
pub use monotelemetry_core::scopes;

#[doc(hidden)]
pub mod __private {
    pub use monotelemetry_core::__private::*;
    pub use monotelemetry_macros::__fields;
}

mod sink;
pub use self::sink::FilterSink;
pub use self::sink::FnSink;
pub use self::sink::JsonSink;
pub use self::sink::MemorySink;
pub use self::sink::MultiSink;
pub use self::sink::NameFilterSink;
pub use self::sink::TerminalSink;

mod json;
mod macros;

pub fn init(service: &str) -> Result<(), SetGlobalEmitterError> {
    Emitter::builder()
        .source("service", service)
        .sink(JsonSink::stdout())
        .build()
        .install()
}
