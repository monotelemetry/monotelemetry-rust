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

pub use baggage;
pub use baggage::Baggage;
pub use jiff::Timestamp;

#[doc(hidden)]
pub mod __private {
    pub use monotelemetry_macros::__fields;

    pub use crate::emitter::emit_at;
    pub use crate::emitter::emit_record;
    pub use crate::emitter::emit_static;
    pub use crate::scope::Origin;
    pub use crate::scope::event_propagation;
    pub use crate::scope::origin;
    pub use crate::scope::propagation;
    pub use crate::scope::set_propagation;
    pub use crate::value::ToValue;
    pub use crate::value::Wrap;
}

mod emitter;
pub use self::emitter::Emitter;
pub use self::emitter::EmitterBuilder;
pub use self::emitter::PendingEvent;
pub use self::emitter::SetGlobalEmitterError;

mod event;
pub use self::event::Event;
pub use self::event::Fields;
pub use self::event::OwnedEvent;

mod scope;
pub use self::scope::InScope;
pub use self::scope::Scope;
pub use self::scope::ScopeGuard;
pub use self::scope::Scoped;

mod sink;
pub use self::sink::FilterSink;
pub use self::sink::JsonSink;
pub use self::sink::MemorySink;
pub use self::sink::MultiSink;
pub use self::sink::NameFilterSink;
pub use self::sink::Sink;
pub use self::sink::TerminalSink;

mod value;
pub use self::value::Value;
pub use self::value::debug;
pub use self::value::display;

mod visit;
pub use self::visit::ValueVisitor;

mod json;
mod macros;

pub fn init(service: &str) -> Result<(), SetGlobalEmitterError> {
    Emitter::builder()
        .source("service", service)
        .sink(JsonSink::stdout())
        .build()
        .install()
}
