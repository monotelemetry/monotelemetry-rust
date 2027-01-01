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
use monotelemetry::ScopedExt;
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
        let _guard = request.clone().bind();
        app.install().unwrap();
        assert_eq!(Context::current(), request);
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
    let _context = Context::from(incoming.clone()).bind();
    let _other = OTHER_CONTEXT
        .value(Context::default().with("user_id", "external"))
        .bind();
    let _disabled = OTHER_EMITTER.value(Emitter::default()).bind();
    let trace = TraceContext::from_headers(
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        None,
    )
    .unwrap();
    let _trace = OTHER_TRACE.value(trace).bind();
    {
        let _guard = Context::current().with("post_id", "P42").bind();
        assert!(propagation::trace_context(&Scope::current()).is_none());
        assert_eq!(
            OTHER_CONTEXT.get().unwrap().get("user_id"),
            Some("external")
        );
        let baggage = Baggage::from(Context::current());
        assert_eq!(
            baggage.properties("user_id"),
            incoming.properties("user_id")
        );
        monotelemetry::event!("comment.posted");
    }
    let row = output.take().pop().unwrap();
    assert_eq!(row.context.get("post_id"), Some("P42"));
    assert_eq!(row.context.get("user_id"), Some("U7"));
    assert_eq!(Baggage::from(Context::current()), incoming);
}

#[test]
fn binding_fields_leaves_live_keys_and_emitters_independent() {
    static TENANT: Key<&str> = Key::new();

    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    let _app = app.bind();
    let _tenant = TENANT.value("outer").bind();
    let inner = TENANT.value("inner").bind();
    let other = Emitter::default();
    let route = other.bind();
    let fields = Context::current().with("file_id", "F42").bind();
    let saved: scopes::Scope = Scope::current();
    drop(inner);
    drop(route);
    assert_eq!(TENANT.get(), Some("outer"));
    monotelemetry::event!("file.uploaded");
    drop(fields);
    assert!(Context::current().is_empty());
    let records = events.take();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].context.get("file_id"), Some("F42"));
    assert_eq!(saved.get(&TENANT), Some(&"inner"));
    assert_eq!(Context::from(&saved), records[0].context);
}

#[tokio::test]
async fn replacing_context_in_a_snapshot_preserves_its_trace_emitter_and_external_keys() {
    static TENANT: Key<&str> = Key::new();

    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let base = propagation::receive(
        &Scope::current().with(&app).with(TENANT.value("request")),
        |name| match name {
            "baggage" => Some("project_id=P7;local".as_bytes()),
            "traceparent" => Some(parent.as_bytes()),
            _ => None,
        },
    );
    let fields = Context::from(&base).with("file_id", "F42");
    let task = base.with(fields);
    assert_eq!(Context::from(&base).get("file_id"), None);
    assert!(Context::from(&base.with(Context::default())).is_empty());
    tokio::spawn(
        async move {
            tokio::task::yield_now().await;
            assert_eq!(TENANT.get(), Some("request"));
            assert_eq!(
                propagation::trace_context(&Scope::current())
                    .unwrap()
                    .traceparent(),
                parent
            );
            monotelemetry::event!("file.indexed");
        }
        .in_scope(task),
    )
    .await
    .unwrap();
    assert!(TENANT.get().is_none());
    assert!(Context::current().is_empty());
    let record = events.take().pop().unwrap();
    assert_eq!(record.context.get("file_id"), Some("F42"));
    assert_eq!(
        Baggage::from(record.context).to_header().unwrap(),
        "project_id=P7;local,file_id=F42"
    );
}
