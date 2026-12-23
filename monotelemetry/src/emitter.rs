use std::fmt;
use std::sync::Arc;
use std::sync::OnceLock;

use monotelemetry_baggage::__private::StaticFields;

use crate::Baggage;
use crate::Event;
use crate::Fields;
use crate::Scope;
use crate::Sink;
use crate::Timestamp;
use crate::scope::Emitting;

pub(crate) static GLOBAL: OnceLock<Scope> = OnceLock::new();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetGlobalEmitterError;

impl fmt::Display for SetGlobalEmitterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a global MonoTelemetry emitter is already installed")
    }
}

impl std::error::Error for SetGlobalEmitterError {}

struct Inner {
    resource: StaticFields<2>,
    sinks: Vec<Box<dyn Sink>>,
}

#[derive(Clone)]
pub struct Emitter(Arc<Inner>);

impl Default for Emitter {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl Emitter {
    pub fn builder() -> EmitterBuilder {
        EmitterBuilder::default()
    }

    pub fn scope(&self) -> Scope {
        Scope::new(self.clone())
    }

    pub fn install(&self) -> Result<(), SetGlobalEmitterError> {
        GLOBAL.set(self.scope()).map_err(|_| SetGlobalEmitterError)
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
    resource: &'a StaticFields<2>,
    context: &'a Baggage,
    first: &'a dyn Sink,
    rest: &'a [Box<dyn Sink>],
}

impl PendingEvent<'_> {
    pub fn emit(self, body: Fields<'_>) {
        let resource = self.resource.base();
        self.dispatch(resource, body);
    }

    fn dispatch(self, resource: &Baggage, body: Fields<'_>) {
        let Some(_guard) = Emitting::enter() else {
            return;
        };
        let event = Event {
            time: Timestamp::now(),
            name: self.name,
            resource,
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

#[inline]
pub fn emit_static(
    pending: PendingEvent<'_>,
    values: &'static [&'static str; 2],
    body: Fields<'_>,
) {
    let resource = pending.resource.bind(values);
    pending.dispatch(&resource, body);
}

pub fn emit_record(
    pending: PendingEvent<'_>,
    target: &str,
    module: Option<&str>,
    file: Option<&str>,
    line: Option<u32>,
    body: Fields<'_>,
) {
    let source = if target.is_empty() {
        module.unwrap_or_default()
    } else {
        target
    };
    let file = file.unwrap_or_default();
    let base = pending.resource.base();
    let resource = match line {
        Some(line) => base.with_many(
            [
                (!source.is_empty()).then_some(("source", format_args!("{source}"))),
                Some(("location", format_args!("{file}:{line}"))),
            ]
            .into_iter()
            .flatten(),
        ),
        None => base.with_many(
            [("source", source), ("location", file)]
                .into_iter()
                .filter(|(_, value)| !value.is_empty()),
        ),
    };
    pending.dispatch(&resource, body);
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
        Emitter(Arc::new(Inner {
            resource: StaticFields::new(self.resource, ["source", "location"]),
            sinks: self.sinks,
        }))
    }
}
