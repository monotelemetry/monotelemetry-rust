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
use crate::scope::Origin;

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
    source: StaticFields<2>,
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
        let _guard = Emitting::enter(Origin::Event)?;
        let mut sinks = self.0.sinks.iter();
        let first = sinks.find(|sink| sink.enabled(name))?;
        Some(PendingEvent {
            name,
            source: &self.0.source,
            context,
            first: first.as_ref(),
            rest: sinks.as_slice(),
        })
    }
}

pub struct PendingEvent<'a> {
    name: &'static str,
    source: &'a StaticFields<2>,
    context: &'a Baggage,
    first: &'a dyn Sink,
    rest: &'a [Box<dyn Sink>],
}

impl PendingEvent<'_> {
    pub fn emit(self, body: Fields<'_>) {
        let source = self.source.base();
        self.dispatch(source, body, Timestamp::now(), Origin::Event);
    }

    fn dispatch(self, source: &Baggage, body: Fields<'_>, time: Timestamp, origin: Origin) {
        let Some(_guard) = Emitting::enter(origin) else {
            return;
        };
        let event = Event {
            time,
            name: self.name,
            source,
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
    let source = pending.source.bind(values);
    pending.dispatch(&source, body, Timestamp::now(), Origin::Event);
}

pub fn emit_at(
    pending: PendingEvent<'_>,
    time: Timestamp,
    component: &str,
    location: Option<&str>,
    body: Fields<'_>,
) {
    let mut source = pending.source.base().with("component", component);
    if let Some(location) = location {
        source = source.with("location", location);
    }
    pending.dispatch(&source, body, time, Origin::Event);
}

pub fn emit_record(
    pending: PendingEvent<'_>,
    origin: Origin,
    target: &str,
    module: Option<&str>,
    file: Option<&str>,
    line: Option<u32>,
    body: Fields<'_>,
) {
    let component = if target.is_empty() {
        module.unwrap_or_default()
    } else {
        target
    };
    let file = file.unwrap_or_default();
    let base = pending.source.base();
    let source = match line {
        Some(line) => base.with_many(
            [
                (!component.is_empty()).then_some(("component", format_args!("{component}"))),
                Some(("location", format_args!("{file}:{line}"))),
            ]
            .into_iter()
            .flatten(),
        ),
        None => base.with_many(
            [("component", component), ("location", file)]
                .into_iter()
                .filter(|(_, value)| !value.is_empty()),
        ),
    };
    pending.dispatch(&source, body, Timestamp::now(), origin);
}

#[derive(Default)]
pub struct EmitterBuilder {
    source: Baggage,
    sinks: Vec<Box<dyn Sink>>,
}

impl EmitterBuilder {
    pub fn source_fields(&self) -> &Baggage {
        &self.source
    }

    pub fn source(mut self, key: impl AsRef<str>, value: impl fmt::Display) -> Self {
        self.source = self.source.with(key, value);
        self
    }

    pub fn sink(mut self, sink: impl Sink) -> Self {
        self.sinks.push(Box::new(sink));
        self
    }

    pub fn build(self) -> Emitter {
        Emitter(Arc::new(Inner {
            source: StaticFields::new(self.source, ["component", "location"]),
            sinks: self.sinks,
        }))
    }
}
