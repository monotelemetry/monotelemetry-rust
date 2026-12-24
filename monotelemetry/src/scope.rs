use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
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
    static CURRENT: RefCell<Option<Scope>> = const { RefCell::new(None) };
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

impl Scope {
    pub(crate) fn new(emitter: Emitter) -> Self {
        Self {
            emitter,
            context: Baggage::default(),
        }
    }

    pub fn current() -> Self {
        Self::current_if(|_| true).unwrap_or_default()
    }

    pub fn current_if_enabled() -> Option<Self> {
        if EMITTING.try_with(|slot| slot.borrow().is_some()).ok()? {
            return None;
        }
        Self::current_if(Emitter::enabled)
    }

    pub fn suppress<R>(f: impl FnOnce() -> R) -> R {
        let _guard = Emitting::enter(Origin::Event);
        f()
    }

    fn current_if(enabled: impl FnOnce(&Emitter) -> bool) -> Option<Self> {
        CURRENT
            .try_with(|slot| {
                let active = slot.borrow();
                let scope = active.as_ref().or_else(|| GLOBAL.get())?;
                enabled(&scope.emitter).then(|| scope.clone())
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
        self.with_context(self.context.with(key, value))
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.context.get(key)
    }

    pub fn run_sync<R>(&self, f: impl FnOnce() -> R) -> R {
        struct Restore(Option<Scope>);

        impl Drop for Restore {
            fn drop(&mut self) {
                let _ = CURRENT.try_with(|slot| slot.replace(self.0.take()));
            }
        }

        let _restore = CURRENT.try_with(|slot| Restore(slot.replace(Some(self.clone()))));
        f()
    }

    pub fn run_async<F: Future>(&self, f: impl FnOnce() -> F) -> Scoped<F> {
        self.bind(self.run_sync(f))
    }

    pub fn bind<T: InScope<K>, K: ?Sized>(&self, task: T) -> T::Scoped {
        task.with_scope(self.clone())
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
        Box::new(move || scope.run_sync(self))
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
            this.scope.run_sync(|| this.inner.set(None));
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
        this.scope
            .run_sync(|| this.inner.as_pin_mut().unwrap().poll(cx))
    }
}

impl<S: Stream> Stream for Scoped<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        this.scope
            .run_sync(|| this.inner.as_pin_mut().unwrap().poll_next(cx))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.scope
            .run_sync(|| self.inner.as_ref().unwrap().size_hint())
    }
}
