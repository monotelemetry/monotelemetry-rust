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

use baggage::Baggage;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::propagation;
use monotelemetry::propagation::TraceContext;
use monotelemetry_test::Recorder;
use scopes::Key;

#[test]
fn global_emitter_does_not_capture_the_installing_threads_context() {
    let log = Recorder::default();
    let app = Emitter::builder().sink(log.clone()).build();
    let request = Context::from(Baggage::from_header("user_id=U7;origin=edge;flag").unwrap());
    {
        let _guard = Scope::current().with_context(request.clone()).enter();
        app.install().unwrap();
        assert_eq!(Scope::current().context(), request);
        monotelemetry::event!("inside");
    }
    monotelemetry::event!("outside");
    std::thread::spawn(|| monotelemetry::event!("thread"))
        .join()
        .unwrap();
    let events = log.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].context, request);
    assert_eq!(
        serde_json::to_value(&events[0]).unwrap()["context"],
        serde_json::json!({"user_id":"U7"})
    );
    assert!(events[1].context.is_empty());
    assert!(events[2].context.is_empty());
}

#[test]
fn external_keys_of_the_same_types_do_not_affect_mtel_bindings() {
    static OTHER_CONTEXT: Key<Context> = Key::new();
    static OTHER_EMITTER: Key<Emitter> = Key::new();
    static OTHER_TRACE: Key<TraceContext> = Key::new();

    let output = Recorder::default();
    let emitter = Emitter::builder().sink(output.clone()).build();
    let incoming = Baggage::from_header("user_id=U7;origin=edge;flag").unwrap();
    let _emitter = emitter.bind();
    let _context = Scope::current()
        .with_context(incoming.clone().into())
        .enter();
    let _other = OTHER_CONTEXT.bind(Scope::default().with("user_id", "external").context());
    let _disabled = OTHER_EMITTER.bind(Emitter::default());
    let _trace = OTHER_TRACE.bind(
        TraceContext::from_headers(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            None,
        )
        .unwrap(),
    );
    {
        let _guard = Scope::current().with("post_id", "P42").enter();
        assert!(propagation::trace_context(&Scope::current()).is_none());
        assert_eq!(
            OTHER_CONTEXT.get().unwrap().get("user_id"),
            Some("external")
        );
        let baggage = Baggage::from(Scope::current().context());
        assert_eq!(
            baggage.properties("user_id"),
            incoming.properties("user_id")
        );
        monotelemetry::event!("comment.posted");
    }
    let row = output.take().pop().unwrap();
    assert_eq!(row.context.get("post_id"), Some("P42"));
    assert_eq!(row.context.get("user_id"), Some("U7"));
    assert_eq!(Baggage::from(Scope::current().context()), incoming);
}
