#![forbid(unsafe_code)]

pub use daymark_baggage::Baggage;
pub use jiff::Timestamp;

mod context;
pub use self::context::Context;

mod emitter;
pub use self::emitter::Emitter;
pub use self::emitter::EmitterBuilder;
pub use self::emitter::PendingEvent;
pub use self::emitter::SetGlobalEmitterError;

mod event;
pub use self::event::Event;
pub use self::event::EventName;
pub use self::event::Fields;
pub use self::event::OwnedEvent;

mod json;
mod value;
pub use self::value::Value;
pub use self::value::debug;
pub use self::value::display;

#[doc(hidden)]
pub mod __private {
    pub use daymark_macros::__fields;

    pub use crate::value::ToValue;
    pub use crate::value::Wrap;
}

mod sink;
pub use self::sink::JsonSink;
pub use self::sink::MemorySink;
pub use self::sink::Sink;
pub use self::sink::TerminalSink;

mod macros;

mod visit;
pub use self::visit::ValueVisitor;
