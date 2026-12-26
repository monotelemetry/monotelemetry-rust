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

use std::fmt;
use std::io;
use std::sync::Arc;
use std::sync::OnceLock;

use scopes::Key;
use scopes::ScopeGuard;
use serde::Serialize;
use serde_json::Map;
use serde_json::Value as Json;
use smallvec::SmallVec;

use crate::Event;
use crate::Fields;
use crate::Scope;
use crate::Sink;
use crate::Timestamp;
use crate::Value;
use crate::scope::Emitting;
use crate::scope::Origin;
use crate::sink::Drain;
use crate::sink::Route;

pub static EMITTER: Key<Emitter> = Key::new();
pub(crate) static GLOBAL: OnceLock<Emitter> = OnceLock::new();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetGlobalEmitterError;

impl fmt::Display for SetGlobalEmitterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a global MonoTelemetry emitter is already installed")
    }
}

impl std::error::Error for SetGlobalEmitterError {}

struct Inner {
    source: Map<String, Json>,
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

    pub fn bind(&self) -> ScopeGuard {
        EMITTER.bind(self.clone())
    }

    pub fn scope(&self) -> Scope {
        Scope::current().with_emitter(self)
    }

    pub fn install(&self) -> Result<(), SetGlobalEmitterError> {
        GLOBAL.set(self.clone()).map_err(|_| SetGlobalEmitterError)
    }

    pub async fn flush(&self) -> io::Result<()> {
        self.finish(false).await
    }

    pub async fn shutdown(&self) -> io::Result<()> {
        self.finish(true).await
    }

    #[cfg(feature = "blocking")]
    pub fn blocking_flush(&self) -> io::Result<()> {
        futures_executor::block_on(self.flush())
    }

    #[cfg(feature = "blocking")]
    pub fn blocking_shutdown(&self) -> io::Result<()> {
        futures_executor::block_on(self.shutdown())
    }

    async fn finish(&self, shutdown: bool) -> io::Result<()> {
        let mut drain = Drain::new(shutdown);
        for sink in &self.0.sinks {
            sink.drain(&mut drain);
        }
        drain.run().await
    }

    pub(crate) fn enabled(&self) -> bool {
        !self.0.sinks.is_empty()
    }

    pub(crate) fn prepare<'a>(
        &'a self,
        scope: &'a Scope,
        name: &'static str,
    ) -> Option<PendingEvent<'a>> {
        let _guard = Emitting::enter(Origin::Event)?;
        let mut route = Route::default();
        if !route.select(&self.0.sinks, name) {
            return None;
        }
        Some(PendingEvent {
            name,
            source: &self.0.source,
            scope,
            route,
            sinks: &self.0.sinks,
        })
    }
}

pub struct PendingEvent<'a> {
    name: &'static str,
    source: &'a Map<String, Json>,
    scope: &'a Scope,
    route: Route,
    sinks: &'a [Box<dyn Sink>],
}

impl PendingEvent<'_> {
    pub fn emit(self, body: Fields<'_>) {
        self.dispatch(None, None, body, Timestamp::now(), Origin::Event);
    }

    fn dispatch(
        mut self,
        component: Option<&str>,
        location: Option<&str>,
        body: Fields<'_>,
        time: Timestamp,
        origin: Origin,
    ) {
        let Some(_guard) = Emitting::enter(origin) else {
            return;
        };
        let mut source: SmallVec<[(&str, Value<'_>); 8]> =
            SmallVec::with_capacity(self.source.len() + 2);
        for (key, value) in self.source {
            source.push((key, value.into()));
        }
        if let Some(component) = component
            && !self.source.contains_key("component")
        {
            source.push(("component", component.into()));
        }
        if let Some(location) = location
            && !self.source.contains_key("location")
        {
            source.push(("location", location.into()));
        }
        let event = Event {
            time,
            name: self.name,
            source: Fields(&source),
            context: self.scope.context(),
            body,
        };
        let _scope = self.scope.enter();
        self.route.deliver(self.sinks, &event);
    }
}

#[inline]
pub fn emit_static(
    pending: PendingEvent<'_>,
    values: &'static [&'static str; 2],
    body: Fields<'_>,
) {
    pending.dispatch(
        Some(values[0]),
        Some(values[1]),
        body,
        Timestamp::now(),
        Origin::Event,
    );
}

pub fn emit_at(
    pending: PendingEvent<'_>,
    time: Timestamp,
    component: &str,
    location: Option<&str>,
    body: Fields<'_>,
) {
    pending.dispatch(Some(component), location, body, time, Origin::Event);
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
    let formatted;
    let location = match line {
        Some(line) => {
            formatted = format!("{file}:{line}");
            Some(formatted.as_str())
        }
        None if !file.is_empty() => Some(file),
        None => None,
    };
    pending.dispatch(
        (!component.is_empty()).then_some(component),
        location,
        body,
        Timestamp::now(),
        origin,
    );
}

#[derive(Default)]
pub struct EmitterBuilder {
    source: Map<String, Json>,
    sinks: Vec<Box<dyn Sink>>,
}

impl EmitterBuilder {
    pub fn source_fields(&self) -> &Map<String, Json> {
        &self.source
    }

    pub fn source(mut self, key: impl Into<String>, value: impl Serialize) -> Self {
        self.source
            .insert(key.into(), serde_json::to_value(value).unwrap_or_default());
        self
    }

    pub fn sink(mut self, sink: impl Sink) -> Self {
        self.sinks.push(Box::new(sink));
        self
    }

    pub fn build(self) -> Emitter {
        Emitter(Arc::new(Inner {
            source: self.source,
            sinks: self.sinks,
        }))
    }
}
