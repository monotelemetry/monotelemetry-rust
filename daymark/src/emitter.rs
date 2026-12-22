use std::fmt;
use std::sync::Arc;
use std::sync::OnceLock;

use crate::Baggage;
use crate::Context;
use crate::Event;
use crate::EventName;
use crate::Fields;
use crate::Sink;
use crate::Timestamp;
use crate::context::Emitting;

pub(crate) static GLOBAL: OnceLock<Context> = OnceLock::new();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetGlobalEmitterError;

impl fmt::Display for SetGlobalEmitterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a global Daymark emitter is already installed")
    }
}

impl std::error::Error for SetGlobalEmitterError {}

type Filter = dyn Fn(&str) -> bool + Send + Sync;

struct Output {
    filter: Option<Box<Filter>>,
    sink: Box<dyn Sink>,
}

impl Output {
    fn accepts(&self, name: &str) -> bool {
        self.filter.as_ref().is_none_or(|accepts| accepts(name))
    }
}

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
        !self.0.outputs.is_empty()
    }

    pub(crate) fn prepare<'a>(
        &'a self,
        context: &'a Baggage,
        name: EventName<'a>,
    ) -> Option<PendingEvent<'a>> {
        let _guard = Emitting::enter()?;
        let mut outputs = self.0.outputs.iter();
        let first = outputs.find(|output| output.accepts(&name))?;
        Some(PendingEvent {
            name,
            resource: &self.0.resource,
            context,
            first: &*first.sink,
            rest: outputs.as_slice(),
        })
    }
}

pub struct PendingEvent<'a> {
    name: EventName<'a>,
    resource: &'a Baggage,
    context: &'a Baggage,
    first: &'a dyn Sink,
    rest: &'a [Output],
}

impl PendingEvent<'_> {
    pub fn emit(self, body: Fields<'_>) {
        let Some(_guard) = Emitting::enter() else {
            return;
        };
        let event = Event {
            ts: Timestamp::now(),
            name: self.name,
            resource: self.resource,
            context: self.context,
            body,
        };
        self.first.emit(&event);
        for output in self.rest {
            if output.accepts(&self.name) {
                output.sink.emit(&event);
            }
        }
    }
}

#[derive(Default)]
pub struct EmitterBuilder {
    resource: Baggage,
    outputs: Vec<Output>,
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
        self.outputs.push(Output {
            filter: None,
            sink: Box::new(sink),
        });
        self
    }

    pub fn sink_if(
        mut self,
        accepts: impl Fn(&str) -> bool + Send + Sync + 'static,
        sink: impl Sink,
    ) -> Self {
        self.outputs.push(Output {
            filter: Some(Box::new(accepts)),
            sink: Box::new(sink),
        });
        self
    }

    pub fn build(self) -> Emitter {
        Emitter(Arc::new(self))
    }
}
