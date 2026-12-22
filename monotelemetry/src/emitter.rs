use std::fmt;
use std::sync::Arc;
use std::sync::OnceLock;

use crate::Baggage;
use crate::Context;
use crate::Event;
use crate::Fields;
use crate::Sink;
use crate::Timestamp;
use crate::context::Emitting;

pub(crate) static GLOBAL: OnceLock<Context> = OnceLock::new();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetGlobalEmitterError;

impl fmt::Display for SetGlobalEmitterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a global MonoTelemetry emitter is already installed")
    }
}

impl std::error::Error for SetGlobalEmitterError {}

#[derive(Clone, Default)]
pub struct Emitter(Arc<EmitterBuilder>);

impl Emitter {
    pub fn builder() -> EmitterBuilder {
        EmitterBuilder::default()
    }

    pub fn context(&self) -> Context {
        Context::new(self.clone())
    }

    pub fn install(&self) -> Result<(), SetGlobalEmitterError> {
        GLOBAL
            .set(self.context())
            .map_err(|_| SetGlobalEmitterError)
    }

    pub(crate) fn enabled(&self) -> bool {
        !self.0.sinks.is_empty()
    }

    pub(crate) fn prepare<'a>(
        &'a self,
        context: &'a Baggage,
        name: &'static str,
    ) -> Option<PendingEvent<'a>> {
        let _guard = Emitting::enter()?;
        let mut sinks = self.0.sinks.iter();
        let first = sinks.find(|sink| sink.enabled(name))?;
        Some(PendingEvent {
            name,
            resource: &self.0.resource,
            context,
            first: first.as_ref(),
            rest: sinks.as_slice(),
        })
    }
}

pub struct PendingEvent<'a> {
    name: &'static str,
    resource: &'a Baggage,
    context: &'a Baggage,
    first: &'a dyn Sink,
    rest: &'a [Box<dyn Sink>],
}

impl PendingEvent<'_> {
    pub fn emit(self, body: Fields<'_>) {
        let Some(_guard) = Emitting::enter() else {
            return;
        };
        let event = Event {
            time: Timestamp::now(),
            name: self.name,
            resource: self.resource,
            context: self.context,
            body,
        };
        self.first.emit(&event);
        for sink in self.rest {
            if sink.enabled(self.name) {
                sink.emit(&event);
            }
        }
    }
}

#[derive(Default)]
pub struct EmitterBuilder {
    resource: Baggage,
    sinks: Vec<Box<dyn Sink>>,
}

impl EmitterBuilder {
    pub fn resources(&self) -> &Baggage {
        &self.resource
    }

    pub fn resource(mut self, key: impl AsRef<str>, value: impl fmt::Display) -> Self {
        self.resource = self.resource.with(key, value);
        self
    }

    pub fn sink(mut self, sink: impl Sink) -> Self {
        self.sinks.push(Box::new(sink));
        self
    }

    pub fn build(self) -> Emitter {
        Emitter(Arc::new(self))
    }
}
