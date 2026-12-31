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

use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry::sink::Drain;
use monotelemetry::sink::FilterSink;
use monotelemetry::sink::JsonSink;
use monotelemetry_test::Recorder;

struct Redact<S>(S);

impl<S: Sink> Sink for Redact<S> {
    fn enabled(&self, name: &str) -> bool {
        self.0.enabled(name)
    }

    fn emit(&self, mut event: Event) {
        if let Some(secret) = event.body.get_mut("authorization") {
            *secret = "[REDACTED]".into();
        }
        self.0.emit(event);
    }

    fn drains(&self, register: &mut dyn FnMut(&Drain)) {
        self.0.drains(register);
    }
}

fn main() {
    let all = Recorder::default();
    let audit = Recorder::default();
    let emitter = Emitter::builder()
        .source("service", "billing")
        .sink(Redact(all.clone()))
        .sink(Redact(JsonSink::default()))
        .sink(Redact(FilterSink::by_name(audit.clone(), |name| {
            name == "payment.finished"
        })))
        .build();
    emitter.install().unwrap();
    {
        let _scope = Scope::current().with("order_id", "ord-42").enter();
        monotelemetry::event!("payment.retry", attempt = 2);
        monotelemetry::event!(
            "payment.finished",
            outcome = "ok",
            authorization = "private"
        );
    }
    let events = all.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].body["authorization"], "[REDACTED]");
    assert_eq!(audit.take(), events[1..]);
}
