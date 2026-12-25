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

use std::any::Any;
use std::cell::RefCell;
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

type Propagation = Arc<dyn Any + Send + Sync>;

struct Emission {
    origin: Origin,
    propagation: Option<Propagation>,
}

thread_local! {
    static CURRENT: RefCell<Vec<(u64, Binding)>> = const { RefCell::new(Vec::new()) };
    static EMITTING: RefCell<Option<Emission>> = const { RefCell::new(None) };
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
    EMITTING.with_borrow(|current| match current {
        Some(emission) => emission.origin.clone(),
        None => Origin::Event,
    })
}

pub(crate) struct Emitting;

impl Emitting {
    pub fn enter(origin: Origin, scope: Option<&Scope>) -> Option<Self> {
        EMITTING
            .try_with(|slot| {
                let mut active = slot.borrow_mut();
                if active.is_some() {
                    return None;
                }
                *active = Some(Emission {
                    origin,
                    propagation: scope.and_then(|scope| scope.binding.propagation.clone()),
                });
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
    binding: Binding,
    context: Baggage,
}

#[derive(Clone, Default)]
struct Binding {
    emitter: Emitter,
    propagation: Option<Propagation>,
}

impl Binding {
    #[inline]
    fn current() -> Option<Self> {
        let local = CURRENT
            .try_with(|slot| slot.borrow().last().map(|(_, binding)| binding.clone()))
            .ok()?;
        if local.is_some() {
            return local;
        }
        GLOBAL.get().map(|emitter| Self {
            emitter: emitter.clone(),
            propagation: None,
        })
    }

    fn current_propagation() -> Option<Propagation> {
        CURRENT
            .try_with(|slot| {
                let stack = slot.borrow();
                let (_, binding) = stack.last()?;
                binding.propagation.clone()
            })
            .ok()?
    }
}

pub fn set_propagation<T: Any + Send + Sync>(scope: &mut Scope, value: Option<T>) {
    scope.binding.propagation = value.map(|value| Arc::new(value) as Propagation);
}

pub fn propagation<T: Any + Send + Sync>(scope: &Scope) -> Option<&T> {
    scope.binding.propagation.as_ref()?.downcast_ref()
}

pub fn event_propagation<T: Any + Send + Sync>() -> Option<Arc<T>> {
    let value = EMITTING.with_borrow(|current| match current {
        Some(emission) => emission.propagation.clone(),
        None => Binding::current_propagation(),
    });
    value?.downcast().ok()
}

#[must_use = "Keep the guard alive for the synchronous scope. Drop it before awaiting."]
pub struct ScopeGuard {
    _baggage: baggage::BaggageGuard,
    _binding: BindingGuard,
}

struct BindingGuard {
    id: Option<u64>,
    thread: PhantomData<Rc<()>>,
}

impl Drop for BindingGuard {
    fn drop(&mut self) {
        let Some(id) = self.id else {
            return;
        };
        let _ = CURRENT.try_with(|slot| {
            let mut stack = slot.borrow_mut();
            let index = stack.iter().rposition(|(active, _)| *active == id)?;
            Some(stack.remove(index))
        });
    }
}

impl Scope {
    pub(crate) fn for_emitter(emitter: Emitter) -> Self {
        Self {
            binding: Binding {
                emitter,
                propagation: Binding::current_propagation(),
            },
            context: Baggage::current(),
        }
    }

    #[inline]
    pub fn current() -> Self {
        Self {
            binding: Binding::current().unwrap_or_default(),
            context: Baggage::current(),
        }
    }

    #[inline]
    pub fn current_if_enabled() -> Option<Self> {
        if EMITTING.try_with(|slot| slot.borrow().is_some()).ok()? {
            return None;
        }
        let binding = Binding::current()?;
        if !binding.emitter.enabled() {
            return None;
        }
        Some(Self {
            binding,
            context: Baggage::current(),
        })
    }

    pub fn suppress<R>(f: impl FnOnce() -> R) -> R {
        let _guard = Emitting::enter(Origin::Event, None);
        f()
    }

    pub fn context(&self) -> &Baggage {
        &self.context
    }

    pub fn with_context(&self, context: Baggage) -> Self {
        Self {
            binding: self.binding.clone(),
            context,
        }
    }

    pub fn with_emitter(&self, emitter: &Emitter) -> Self {
        Self {
            binding: Binding {
                emitter: emitter.clone(),
                propagation: self.binding.propagation.clone(),
            },
            context: self.context.clone(),
        }
    }

    pub fn with(&self, key: impl AsRef<str>, value: impl AsRef<str>) -> Self {
        let key = key.as_ref();
        if key.is_empty() {
            return self.clone();
        }
        self.with_context(self.context.clone().with(key, value.as_ref()))
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.context.get(key)
    }

    pub fn enter(&self) -> ScopeGuard {
        let id = CURRENT.try_with(|slot| {
            let mut stack = slot.borrow_mut();
            let id = stack.last().map_or(0, |(id, _)| id + 1);
            stack.push((id, self.binding.clone()));
            id
        });
        ScopeGuard {
            _baggage: self.context.enter(),
            _binding: BindingGuard {
                id: id.ok(),
                thread: PhantomData,
            },
        }
    }

    pub fn run<R>(&self, f: impl FnOnce() -> R) -> R {
        let _guard = self.enter();
        f()
    }

    pub fn prepare(&self, name: &'static str) -> Option<PendingEvent<'_>> {
        self.binding.emitter.prepare(self, name)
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
