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
use std::time::SystemTime;

use scopes::ScopeGuard;
use serde_json::Map;
use serde_json::Value as Json;

use crate::Body;
use crate::Event;
use crate::Scope;
use crate::Source;
use crate::scope::EMITTER;
use crate::scope::Emitting;

pub(crate) static GLOBAL: OnceLock<EmitterHandle> = OnceLock::new();

/// An emitter has already been installed for this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetGlobalEmitterError;

impl fmt::Display for SetGlobalEmitterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a global MonoTelemetry emitter is already installed")
    }
}

impl std::error::Error for SetGlobalEmitterError {}

#[doc(hidden)]
pub trait Dispatch: Send + Sync + 'static {
    fn enabled(&self, name: &str) -> bool;

    fn emit(&self, event: Event);
}

#[doc(hidden)]
#[derive(Clone, Default)]
pub struct EmitterHandle {
    source: Arc<Map<String, Json>>,
    dispatch: Option<Arc<dyn Dispatch>>,
}

impl EmitterHandle {
    pub fn new(source: Map<String, Json>, dispatch: Arc<dyn Dispatch>) -> Self {
        Self {
            source: Arc::new(source),
            dispatch: Some(dispatch),
        }
    }

    pub fn bind(&self) -> ScopeGuard {
        EMITTER.bind(self.clone())
    }

    pub fn install(&self) -> Result<(), SetGlobalEmitterError> {
        GLOBAL.set(self.clone()).map_err(|_| SetGlobalEmitterError)
    }

    pub(crate) fn has_dispatch(&self) -> bool {
        self.dispatch.is_some()
    }

    #[doc(hidden)]
    pub fn prepare<'a>(
        &'a self,
        scope: &'a Scope,
        name: impl Into<Cow<'static, str>>,
    ) -> Option<PendingEvent<'a>> {
        let dispatch = self.dispatch.as_deref()?;
        let _guard = Emitting::enter()?;
        let name = name.into();
        if !dispatch.enabled(&name) {
            return None;
        }
        Some(PendingEvent {
            name,
            dispatch,
            source: &self.source,
            scope,
        })
    }
}

#[doc(hidden)]
pub struct PendingEvent<'a> {
    name: Cow<'static, str>,
    dispatch: &'a dyn Dispatch,
    source: &'a Arc<Map<String, Json>>,
    scope: &'a Scope,
}

#[doc(hidden)]
impl PendingEvent<'_> {
    pub fn emit(
        self,
        component: Option<Cow<'static, Json>>,
        location: Option<Cow<'static, Json>>,
        body: impl FnOnce(&mut Source) -> Body,
        time: SystemTime,
    ) {
        let Some(_guard) = Emitting::enter() else {
            return;
        };
        let _scope = self.scope.enter();
        let mut source = Source::at(self.source, component, location);
        let event = Event {
            time: match time.duration_since(SystemTime::UNIX_EPOCH) {
                Ok(elapsed) => i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX),
                Err(before) => {
                    i64::try_from(-(before.duration().as_nanos() as i128)).unwrap_or(i64::MIN)
                }
            },
            name: self.name,
            context: self.scope.context(),
            body: body(&mut source),
            source,
        };
        self.dispatch.emit(event);
    }

    #[inline(never)]
    pub fn emit_static<const N: usize>(
        self,
        site: &'static OnceLock<(Json, Json)>,
        component: &'static str,
        location: &'static str,
        body: impl FnOnce() -> [(Cow<'static, str>, Json); N],
    ) {
        let (component, location) = site.get_or_init(|| (component.into(), location.into()));
        self.emit(
            Some(Cow::Borrowed(component)),
            Some(Cow::Borrowed(location)),
            |_| Body::from_static(body()),
            SystemTime::now(),
        );
    }
}
