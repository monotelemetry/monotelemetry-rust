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

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;
use std::sync::OnceLock;

use scopes::ScopeGuard;
use serde::Serialize;
use serde_json::Map;
use serde_json::Value as Json;

use crate::Body;
use crate::Event;
use crate::Fields;
use crate::Scope;
use crate::Sink;
use crate::Source;
use crate::Timestamp;
use crate::Value;
use crate::scope::EMITTER;
use crate::scope::Emitting;
use crate::scope::Origin;
use crate::sink::Drain;
use crate::sink::Route;
use crate::sink::warn;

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
    source: Arc<Map<String, Json>>,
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

    pub async fn flush(&self) {
        self.finish(false).await
    }

    pub async fn shutdown(&self) {
        self.finish(true).await
    }

    #[cfg(feature = "blocking")]
    pub fn blocking_flush(&self) {
        futures_executor::block_on(self.flush())
    }

    #[cfg(feature = "blocking")]
    pub fn blocking_shutdown(&self) {
        futures_executor::block_on(self.shutdown())
    }

    async fn finish(&self, shutdown: bool) {
        let mut drain = Drain::new(shutdown);
        for sink in &self.0.sinks {
            sink.drain(&mut drain);
        }
        drain.run().await
    }

    pub(crate) fn enabled(&self) -> bool {
        !self.0.sinks.is_empty()
    }

    #[doc(hidden)]
    pub fn prepare<'a>(&'a self, scope: &'a Scope, name: &'static str) -> Option<PendingEvent<'a>> {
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
    source: &'a Arc<Map<String, Json>>,
    scope: &'a Scope,
    route: Route,
    sinks: &'a [Box<dyn Sink>],
}

impl PendingEvent<'_> {
    pub fn emit(self, body: Fields<'_>) {
        self.dispatch(None, None, || body.into(), Timestamp::now(), Origin::Event);
    }

    fn dispatch(
        mut self,
        component: Option<Cow<'static, str>>,
        location: Option<Cow<'static, str>>,
        body: impl FnOnce() -> Body,
        time: Timestamp,
        origin: Origin,
    ) {
        let Some(_guard) = Emitting::enter(origin) else {
            return;
        };
        let _scope = self.scope.enter();
        let event = Event {
            time,
            name: self.name,
            source: Source::at(self.source, component, location),
            context: self.scope.context(),
            body: body(),
        };
        self.route.deliver(self.sinks, event);
    }
}

#[inline]
pub fn emit_static(
    pending: PendingEvent<'_>,
    values: &'static [&'static str; 2],
    body: &[(&'static str, Value<'_>)],
) {
    pending.dispatch(
        Some(values[0].into()),
        Some(values[1].into()),
        || Body::from_static(body),
        Timestamp::now(),
        Origin::Event,
    );
}

pub fn emit_at(
    pending: PendingEvent<'_>,
    time: Timestamp,
    component: &str,
    location: Option<String>,
    body: Map<String, Json>,
) {
    pending.dispatch(
        Some(component.to_owned().into()),
        location.map(Cow::Owned),
        || body.into(),
        time,
        Origin::Event,
    );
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
    let location = match line {
        Some(line) => Some(Cow::Owned(format!("{file}:{line}"))),
        None if !file.is_empty() => Some(Cow::Owned(file.to_owned())),
        None => None,
    };
    pending.dispatch(
        (!component.is_empty()).then(|| component.to_owned().into()),
        location,
        || body.into(),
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
        self.source.entry(key).or_insert_with(|| {
            serde_json::to_value(value).unwrap_or_else(|_| {
                warn("source", "could not serialize a field, using null");
                Json::Null
            })
        });
        self
    }

    pub fn sink(mut self, sink: impl Sink) -> Self {
        self.sinks.push(Box::new(sink));
        self
    }

    pub fn build(self) -> Emitter {
        Emitter(Arc::new(Inner {
            source: Arc::new(self.source),
            sinks: self.sinks,
        }))
    }
}
