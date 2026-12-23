use std::cell::Cell;
use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task;
use std::task::Poll;

use crate::Baggage;
use crate::Emitter;
use crate::Fields;
use crate::PendingEvent;
use crate::emitter::GLOBAL;

thread_local! {
    static CURRENT: RefCell<Option<Scope>> = const { RefCell::new(None) };
    static EMITTING: Cell<bool> = const { Cell::new(false) };
}

pub(crate) struct Emitting;

impl Emitting {
    pub fn enter() -> Option<Self> {
        if EMITTING.replace(true) {
            return None;
        }
        Some(Self)
    }
}

impl Drop for Emitting {
    fn drop(&mut self) {
        EMITTING.set(false);
    }
}

#[derive(Clone, Default)]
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
        if EMITTING.get() {
            return None;
        }
        Self::current_if(Emitter::enabled)
    }

    pub fn suppress<R>(f: impl FnOnce() -> R) -> R {
        let _guard = Emitting::enter();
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

    pub fn run<R>(&self, f: impl FnOnce() -> R) -> R {
        struct Restore(Option<Scope>);

        impl Drop for Restore {
            fn drop(&mut self) {
                let _ = CURRENT.try_with(|slot| slot.replace(self.0.take()));
            }
        }

        let _restore = CURRENT.try_with(|slot| Restore(slot.replace(Some(self.clone()))));
        f()
    }

    pub fn bind<F: Future>(&self, future: F) -> impl Future<Output = F::Output> + use<F> {
        Bound {
            scope: self.clone(),
            future: Some(future),
        }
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

pin_project_lite::pin_project! {
    struct Bound<F> {
        scope: Scope,
        #[pin]
        future: Option<F>,
    }

    impl<F> PinnedDrop for Bound<F> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            this.scope.run(|| this.future.set(None));
        }
    }
}

impl<F: Future> Future for Bound<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<F::Output> {
        let this = self.project();
        this.scope
            .run(|| this.future.as_pin_mut().unwrap().poll(cx))
    }
}
