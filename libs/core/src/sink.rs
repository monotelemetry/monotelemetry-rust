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

use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::Arc;

use smallvec::SmallVec;

use crate::Event;
use crate::Scope;

#[derive(Default)]
pub struct Route(SmallVec<[usize; 4]>);

impl Route {
    pub fn select(&mut self, sinks: &[Box<dyn Sink>], name: &str) -> bool {
        for (index, sink) in sinks.iter().enumerate() {
            if sink.select(name, self) {
                self.0.push(index);
                return true;
            }
        }
        false
    }

    pub fn deliver(&mut self, sinks: &[Box<dyn Sink>], event: &Event<'_>) {
        if let Some(index) = self.0.pop() {
            sinks[index].deliver(event, self);
            for sink in &sinks[index + 1..] {
                if sink.select(event.name, self) {
                    sink.deliver(event, self);
                }
            }
        }
    }
}

type Delivery<'a> = Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>>;

pub struct Drain<'a> {
    shutdown: bool,
    pending: Vec<(usize, Delivery<'a>)>,
}

impl<'a> Drain<'a> {
    pub(crate) fn new(shutdown: bool) -> Self {
        Self {
            shutdown,
            pending: Vec::new(),
        }
    }

    pub fn add<T>(&mut self, key: &T, task: impl FnOnce(bool) -> Delivery<'a>) {
        let id = std::ptr::from_ref(key).addr();
        if !self.pending.iter().any(|(other, _)| *other == id) {
            self.pending.push((id, task(self.shutdown)));
        }
    }

    pub(crate) async fn run(self) -> io::Result<()> {
        let mut errors = Vec::new();
        for (_, mut task) in self.pending {
            if let Err(error) = poll_fn(|cx| Scope::suppress(|| task.as_mut().poll(cx))).await {
                errors.push(error);
            }
        }
        match errors.len() {
            0 => Ok(()),
            1 => Err(errors.pop().unwrap()),
            _ => Err(io::Error::other(
                errors
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("\n"),
            )),
        }
    }
}

pub trait Sink: Send + Sync + 'static {
    fn enabled(&self, _name: &str) -> bool {
        true
    }

    fn emit(&self, event: &Event<'_>);

    #[doc(hidden)]
    fn select(&self, name: &str, _route: &mut Route) -> bool {
        self.enabled(name)
    }

    #[doc(hidden)]
    fn deliver(&self, event: &Event<'_>, _route: &mut Route) {
        self.emit(event);
    }

    #[doc(hidden)]
    fn drain<'a>(&'a self, _drain: &mut Drain<'a>) {}
}

impl<S: Sink + ?Sized> Sink for Arc<S> {
    fn enabled(&self, name: &str) -> bool {
        (**self).enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        (**self).emit(event);
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        (**self).select(name, route)
    }

    fn deliver(&self, event: &Event<'_>, route: &mut Route) {
        (**self).deliver(event, route);
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        (**self).drain(drain);
    }
}

impl<S: Sink + ?Sized> Sink for Box<S> {
    fn enabled(&self, name: &str) -> bool {
        (**self).enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        (**self).emit(event);
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        (**self).select(name, route)
    }

    fn deliver(&self, event: &Event<'_>, route: &mut Route) {
        (**self).deliver(event, route);
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        (**self).drain(drain);
    }
}

impl<A: Sink, B: Sink> Sink for (A, B) {
    fn enabled(&self, name: &str) -> bool {
        self.0.enabled(name) || self.1.enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        let mut route = Route::default();
        if self.select(event.name, &mut route) {
            self.deliver(event, &mut route);
        }
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        if self.0.select(name, route) {
            route.0.push(0);
        } else if self.1.select(name, route) {
            route.0.push(1);
        } else {
            return false;
        }
        true
    }

    fn deliver(&self, event: &Event<'_>, route: &mut Route) {
        if route.0.pop() == Some(0) {
            self.0.deliver(event, route);
            if !self.1.select(event.name, route) {
                return;
            }
        }
        self.1.deliver(event, route);
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.0.drain(drain);
        self.1.drain(drain);
    }
}
