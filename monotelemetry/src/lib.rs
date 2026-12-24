#![forbid(unsafe_code)]

pub use jiff::Timestamp;
pub use monotelemetry_baggage::Baggage;

mod scope;
pub use self::scope::InScope;
pub use self::scope::Scope;
pub use self::scope::ScopeGuard;
pub use self::scope::Scoped;

mod emitter;
pub use self::emitter::Emitter;
pub use self::emitter::EmitterBuilder;
pub use self::emitter::PendingEvent;
pub use self::emitter::SetGlobalEmitterError;

mod event;
pub use self::event::Event;
pub use self::event::Fields;
pub use self::event::OwnedEvent;

mod json;
mod value;
pub use self::value::Value;
pub use self::value::debug;
pub use self::value::display;

#[doc(hidden)]
pub mod __private {
    pub use monotelemetry_macros::__fields;

    pub use crate::emitter::emit_at;
    pub use crate::emitter::emit_record;
    pub use crate::emitter::emit_static;
    pub use crate::scope::Origin;
    pub use crate::scope::origin;
    pub use crate::value::ToValue;
    pub use crate::value::Wrap;
}

mod sink;
pub use self::sink::Filtered;
pub use self::sink::JsonSink;
pub use self::sink::MemorySink;
pub use self::sink::NameFiltered;
pub use self::sink::Sampled;
pub use self::sink::Sink;
pub use self::sink::TerminalSink;

mod macros;

mod visit;
pub use self::visit::ValueVisitor;

pub fn init(service: &str) -> Result<(), SetGlobalEmitterError> {
    Emitter::builder()
        .source("service", service)
        .sink(JsonSink::stdout())
        .build()
        .install()
}
