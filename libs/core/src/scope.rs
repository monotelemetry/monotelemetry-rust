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

use std::cell::RefCell;
use std::fmt;
use std::sync::Arc;

use scopes::Key;
use scopes::ScopeGuard;

use crate::Context;
use crate::Emitter;
use crate::Fields;
use crate::TraceContext;
use crate::emitter::GLOBAL;
use crate::emitter::PendingEvent;

pub static CONTEXT: Key<Context> = Key::new();
pub static EMITTER: Key<Emitter> = Key::new();
static REMOTE: Key<TraceContext> = Key::new();

thread_local! {
    static EMITTING: RefCell<Option<Origin>> = const { RefCell::new(None) };
}

#[derive(Clone)]
pub enum Origin {
    Event,
    Log {
        level: &'static str,
        explicit_level: bool,
        formatted_message: Option<Arc<str>>,
        error_key: Option<Arc<str>>,
    },
}

pub fn origin() -> Origin {
    EMITTING.with_borrow(|current| current.clone().unwrap_or(Origin::Event))
}

pub(crate) struct Emitting;

impl Emitting {
    pub fn enter(origin: Origin) -> Option<Self> {
        EMITTING
            .try_with(|slot| {
                let mut active = slot.borrow_mut();
                if active.is_some() {
                    return None;
                }
                *active = Some(origin);
                Some(Self)
            })
            .ok()?
    }
}

impl Drop for Emitting {
    fn drop(&mut self) {
        EMITTING.set(None);
    }
}

#[derive(Clone)]
#[must_use = "Enter the returned scope or bind it to work."]
pub struct Scope(scopes::Scope);

impl Default for Scope {
    fn default() -> Self {
        Self(scopes::Scope::new())
    }
}

impl AsRef<scopes::Scope> for Scope {
    fn as_ref(&self) -> &scopes::Scope {
        &self.0
    }
}

impl From<scopes::Scope> for Scope {
    fn from(value: scopes::Scope) -> Self {
        Self(value)
    }
}

impl From<Scope> for scopes::Scope {
    fn from(value: Scope) -> Self {
        value.0
    }
}

#[inline]
pub fn current_or_parent(parent: impl FnOnce() -> Option<Scope>) -> Option<Scope> {
    if EMITTING.try_with(|slot| slot.borrow().is_some()).ok()? {
        return None;
    }
    let mut scope = Scope::current();
    if scope.0.get(&EMITTER).is_none()
        && scope.0.get(&CONTEXT).is_none()
        && scope.trace_context().is_none()
        && let Some(inherited) = parent()
    {
        scope = inherited;
    }
    if !scope.emitter()?.enabled() {
        return None;
    }
    Some(scope)
}

impl Scope {
    #[inline]
    pub fn current() -> Self {
        Self(scopes::Scope::current())
    }

    fn emitter(&self) -> Option<&Emitter> {
        self.0.get(&EMITTER).or_else(|| GLOBAL.get())
    }

    #[doc(hidden)]
    #[inline]
    pub fn current_if_enabled() -> Option<Self> {
        current_or_parent(|| None)
    }

    pub fn suppress<R>(f: impl FnOnce() -> R) -> R {
        let _guard = Emitting::enter(Origin::Event);
        f()
    }

    pub fn context(&self) -> Context {
        self.0.get(&CONTEXT).cloned().unwrap_or_default()
    }

    pub fn trace_context(&self) -> Option<&TraceContext> {
        self.0.get(&REMOTE)
    }

    pub fn with_context(&self, context: Context) -> Self {
        Self(self.0.with(&CONTEXT, context))
    }

    /// Sets the incoming W3C Trace Context, or clears it when given `None`.
    pub fn with_trace_context(&self, trace: impl Into<Option<TraceContext>>) -> Self {
        match trace.into() {
            Some(trace) => Self(self.0.with(&REMOTE, trace)),
            None => Self(self.0.without(&REMOTE)),
        }
    }

    pub fn with_emitter(&self, emitter: &Emitter) -> Self {
        Self(self.0.with(&EMITTER, emitter.clone()))
    }

    pub fn with(&self, key: impl AsRef<str>, value: impl fmt::Display) -> Self {
        self.with_context(self.context().with(key, value))
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(&CONTEXT)?.get(key)
    }

    pub fn enter(&self) -> ScopeGuard {
        self.0.enter()
    }

    #[doc(hidden)]
    pub fn prepare(&self, name: &'static str) -> Option<PendingEvent<'_>> {
        self.emitter()?.prepare(self, name)
    }

    pub fn emit(&self, name: &'static str, body: Fields<'_>) {
        if let Some(pending) = self.prepare(name) {
            pending.emit(body);
        }
    }
}
