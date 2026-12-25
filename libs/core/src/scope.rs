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
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task;
use std::task::Poll;

use futures_core::Stream;

use crate::Baggage;
use crate::Emitter;
use crate::Fields;
use crate::PendingEvent;
use crate::emitter::GLOBAL;

thread_local! {
    static CURRENT: RefCell<Vec<Option<Scope>>> = const { RefCell::new(Vec::new()) };
    static EMITTING: RefCell<Option<Origin>> = const { RefCell::new(None) };
}

#[derive(Clone)]
pub enum Origin {
    Event,
    Log {
        level: &'static str,
        error_key: Option<Arc<str>>,
    },
}

pub fn origin() -> Origin {
    EMITTING.with_borrow(Clone::clone).unwrap_or(Origin::Event)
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

#[derive(Clone, Default)]
#[must_use = "Scope is immutable. Run or bind work with the returned scope."]
pub struct Scope {
    emitter: Emitter,
    context: Baggage,
}

#[must_use = "Keep the guard alive for the synchronous scope. Drop it before awaiting."]
pub struct ScopeGuard {
    index: Option<usize>,
    thread: PhantomData<Rc<()>>,
}

impl Drop for ScopeGuard {
    fn drop(&mut self) {
        let Some(index) = self.index else {
            return;
        };
        let _ = CURRENT.try_with(|slot| {
            let mut stack = slot.borrow_mut();
            let scope = stack[index].take();
            while matches!(stack.last(), Some(None)) {
                stack.pop();
            }
            scope
        });
    }
}

impl Scope {
    pub(crate) fn new(emitter: Emitter) -> Self {
        Self {
            emitter,
            context: Baggage::default(),
        }
    }

    pub fn current() -> Self {
        Self::map_current(Clone::clone).unwrap_or_default()
    }

    pub fn current_if_enabled() -> Option<Self> {
        if EMITTING.try_with(|slot| slot.borrow().is_some()).ok()? {
            return None;
        }
        Self::map_current(|scope| scope.emitter.enabled().then(|| scope.clone()))?
    }

    pub fn suppress<R>(f: impl FnOnce() -> R) -> R {
        let _guard = Emitting::enter(Origin::Event);
        f()
    }

    pub(crate) fn map_current<T>(select: impl FnOnce(&Self) -> T) -> Option<T> {
        CURRENT
            .try_with(|slot| {
                let active = slot.borrow();
                active
                    .last()
                    .and_then(Option::as_ref)
                    .or_else(|| GLOBAL.get())
                    .map(select)
            })
            .ok()
            .flatten()
    }

    pub fn context(&self) -> &Baggage {
        &self.context
    }

    pub fn with_context(&self, context: Baggage) -> Self {
        Self {
            emitter: self.emitter.clone(),
            context,
        }
    }

    pub fn with_emitter(&self, emitter: &Emitter) -> Self {
        Self {
            emitter: emitter.clone(),
            context: self.context.clone(),
        }
    }

    pub fn with(&self, key: impl AsRef<str>, value: impl fmt::Display) -> Self {
        self.with_context(self.context.clone().with(key, value))
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.context.get(key)
    }

    pub fn enter(&self) -> ScopeGuard {
        let index = CURRENT.try_with(|slot| {
            let mut stack = slot.borrow_mut();
            let index = stack.len();
            stack.push(Some(self.clone()));
            index
        });
        ScopeGuard {
            index: index.ok(),
            thread: PhantomData,
        }
    }

    pub fn run<R>(&self, f: impl FnOnce() -> R) -> R {
        let _guard = self.enter();
        f()
    }

    pub fn prepare(&self, name: &'static str) -> Option<PendingEvent<'_>> {
        self.emitter.prepare(&self.context, name)
    }

    pub fn emit(&self, name: &'static str, body: Fields<'_>) {
        if let Some(pending) = self.prepare(name) {
            pending.emit(body);
        }
    }
}

pub trait InScope<K: ?Sized = ()>: Sized {
    type Scoped;

    fn with_scope(self, scope: Scope) -> Self::Scoped;

    fn in_scope(self) -> Self::Scoped {
        self.with_scope(Scope::current())
    }
}

impl<F: Future> InScope for F {
    type Scoped = Scoped<F>;

    fn with_scope(self, scope: Scope) -> Self::Scoped {
        Scoped::new(scope, self)
    }
}

impl<S: Stream> InScope<dyn Stream<Item = S::Item>> for S {
    type Scoped = Scoped<S>;

    fn with_scope(self, scope: Scope) -> Self::Scoped {
        Scoped::new(scope, self)
    }
}

impl<'a, F, R> InScope<dyn FnOnce() -> R + Send + 'a> for F
where
    F: FnOnce() -> R + Send + 'a,
{
    type Scoped = Box<dyn FnOnce() -> R + Send + 'a>;

    fn with_scope(self, scope: Scope) -> Self::Scoped {
        Box::new(move || scope.run(self))
    }
}

pin_project_lite::pin_project! {
    #[must_use]
    pub struct Scoped<T> {
        scope: Scope,
        #[pin]
        inner: Option<T>,
    }

    impl<T> PinnedDrop for Scoped<T> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            this.scope.run(|| this.inner.set(None));
        }
    }
}

impl<T> Scoped<T> {
    fn new(scope: Scope, inner: T) -> Self {
        Self {
            scope,
            inner: Some(inner),
        }
    }

    pub fn scope(&self) -> &Scope {
        &self.scope
    }
}

impl<F: Future> Future for Scoped<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<F::Output> {
        let this = self.project();
        this.scope.run(|| this.inner.as_pin_mut().unwrap().poll(cx))
    }
}

impl<S: Stream> Stream for Scoped<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        this.scope
            .run(|| this.inner.as_pin_mut().unwrap().poll_next(cx))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.scope.run(|| self.inner.as_ref().unwrap().size_hint())
    }
}
