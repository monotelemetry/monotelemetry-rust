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

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

pub use baggage::Baggage;
use monotelemetry_core::__private::Drain;
use monotelemetry_core::__private::Route;
use monotelemetry_core::Event;
use monotelemetry_core::Scope;
use monotelemetry_core::Sink;
use monotelemetry_core::scopes;
use monotelemetry_core::scopes::Key;

#[cfg(feature = "actix")]
mod actix;
#[cfg(feature = "actix")]
pub use self::actix::Actix;
#[cfg(any(feature = "tower", feature = "actix", feature = "poem"))]
mod body;
#[cfg(any(feature = "tower", feature = "actix", feature = "poem"))]
pub use self::body::ScopedBody;
#[cfg(feature = "poem")]
mod poem;
#[cfg(feature = "poem")]
pub use self::poem::Poem;
#[cfg(feature = "tower")]
mod tower;
#[cfg(feature = "tower")]
pub use self::tower::PropagationLayer;
#[cfg(feature = "tower")]
pub use self::tower::PropagationService;
#[cfg(feature = "tower")]
pub use self::tower::ResponseFuture;
mod traceparent;
pub use self::traceparent::TraceParent;
pub use self::traceparent::TraceParentError;

mod baggage_headers;
#[cfg(any(feature = "poem", feature = "reqwest", feature = "tower"))]
mod headers;
#[cfg(feature = "reqwest")]
mod reqwest;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Headers {
    pub baggage: Option<String>,
    pub traceparent: Option<String>,
    pub tracestate: Option<String>,
}

static REMOTE: Key<Remote> = Key::new();

struct Remote {
    parent: TraceParent,
    state: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Propagator {
    trace_context: bool,
}

impl Default for Propagator {
    fn default() -> Self {
        Self {
            trace_context: true,
        }
    }
}

impl Propagator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn trace_context(mut self, enabled: bool) -> Self {
        self.trace_context = enabled;
        self
    }

    pub fn inject(&self, scope: &Scope) -> Headers {
        let mut headers = Headers {
            baggage: baggage_headers::inject(scope.context()),
            ..Headers::default()
        };
        if self.trace_context
            && let Some(remote) = scope.as_ref().get(&REMOTE)
            && active_trace_id().is_none()
        {
            headers.traceparent = Some(remote.parent.to_string());
            headers.tracestate = remote.state.clone();
        }
        headers
    }

    pub fn extract<'a>(
        &self,
        local: &Scope,
        baggage: impl IntoIterator<Item = &'a str>,
        traceparent: Option<&str>,
        tracestate: Option<&str>,
    ) -> Scope {
        let context = baggage_headers::extract(local.context(), baggage);
        let scope = local.with_context(context);
        let remote = if self.trace_context
            && let Some(parent) = traceparent
            && let Some(parent) = TraceParent::parse(parent)
        {
            Some(Remote {
                parent,
                state: tracestate
                    .filter(|s| traceparent::valid_state(s))
                    .map(str::to_owned),
            })
        } else {
            None
        };
        match remote {
            Some(remote) => scope.as_ref().with(&REMOTE, remote).into(),
            None => scope.as_ref().without(&REMOTE).into(),
        }
    }
}

fn active_trace_id() -> Option<String> {
    #[cfg(feature = "opentelemetry")]
    {
        use opentelemetry::trace::TraceContextExt as _;
        opentelemetry::Context::map_current(|cx| {
            let span = cx.span();
            let id = span.span_context();
            id.is_valid().then(|| id.trace_id().to_string())
        })
    }
    #[cfg(not(feature = "opentelemetry"))]
    None
}

#[derive(Clone)]
pub struct TraceIdSink<S>(S);

impl<S: Sink> TraceIdSink<S> {
    pub fn new(inner: S) -> Self {
        Self(inner)
    }
}

impl<S: Sink> Sink for TraceIdSink<S> {
    fn enabled(&self, name: &str) -> bool {
        self.0.enabled(name)
    }

    fn emit(&self, event: &Event<'_>) {
        let mut route = Route::default();
        if self.select(event.name, &mut route) {
            self.deliver(event, &mut route);
        }
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        self.0.select(name, route)
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.0.drain(drain);
    }

    fn deliver(&self, event: &Event<'_>, route: &mut Route) {
        if event.context.get("trace_id").is_some() {
            return self.0.deliver(event, route);
        }
        let context = if let Some(id) = active_trace_id() {
            event.context.clone().with("trace_id", id)
        } else if let Some(remote) = scopes::Scope::current().get(&REMOTE) {
            event
                .context
                .clone()
                .with("trace_id", remote.parent.trace_id())
        } else {
            return self.0.deliver(event, route);
        };
        self.0.deliver(
            &Event {
                context: &context,
                ..*event
            },
            route,
        );
    }
}

#[cfg(any(feature = "actix", feature = "poem", feature = "tower"))]
fn trace_headers<'a>(
    mut parents: impl Iterator<Item = Option<&'a str>>,
    states: impl Iterator<Item = Option<&'a str>>,
) -> (Option<&'a str>, Option<String>) {
    let parent = parents.next().flatten();
    if parent.is_none() || parents.next().is_some() {
        return (None, None);
    }
    let mut joined = String::new();
    for value in states {
        let Some(value) = value else {
            return (parent, None);
        };
        if !joined.is_empty() {
            joined.push(',');
        }
        if joined.len() + value.len() > traceparent::MAX_STATE_BYTES {
            return (parent, None);
        }
        joined.push_str(value);
    }
    (parent, (!joined.is_empty()).then_some(joined))
}

#[cfg(feature = "tower")]
pub fn server_layer(local: Scope) -> PropagationLayer {
    Propagator::new().server_layer(local)
}

#[cfg(feature = "tower")]
pub fn client_layer() -> PropagationLayer {
    Propagator::new().client_layer()
}
