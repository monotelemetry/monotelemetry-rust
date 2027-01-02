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

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry_test::Recorder;
use monotelemetry_tracecontext::TraceIdSink;
use propagation::Protocols;
use scopes::Key;
use tracecontext::TraceContext;

fn read(header: &str) -> Context {
    let request = Protocols::default().receive(&Scope::new(), |name| {
        (name == "baggage").then_some(header.as_bytes())
    });
    Context::from_scope(&request)
}

fn write(context: Context) -> String {
    let request = Scope::new().with(context);
    let headers = Protocols::default().inject(&request, |_| None);
    headers
        .into_iter()
        .find(|(name, _)| *name == "baggage")
        .unwrap()
        .1
        .into_owned()
}

#[test]
fn external_keys_of_the_same_types_do_not_affect_mtel_bindings() {
    static OTHER_CONTEXT: Key<Context> = Key::new();
    static OTHER_EMITTER: Key<Emitter> = Key::new();
    static OTHER_TRACE: Key<TraceContext> = Key::new();

    let output = Recorder::default();
    let emitter = Emitter::builder()
        .sink(TraceIdSink::new(output.clone()))
        .build();
    let incoming = "user_id=U7;origin=edge;flag";
    let _emitter = Scope::bind(emitter);
    let _context = Scope::bind(read(incoming));
    let _other = Scope::bind(OTHER_CONTEXT.value(Context::default().with("user_id", "external")));
    let _disabled = Scope::bind(OTHER_EMITTER.value(Emitter::default()));
    let trace = TraceContext::from_headers(
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        None,
    )
    .unwrap();
    let _trace = Scope::bind(OTHER_TRACE.value(trace));
    {
        let _guard = Scope::bind(Context::current().with("post_id", "P42"));
        assert_eq!(
            OTHER_CONTEXT.get().unwrap().get("user_id"),
            Some("external")
        );
        assert_eq!(
            write(Context::current()),
            "user_id=U7;origin=edge;flag,post_id=P42"
        );
        monotelemetry::event!("comment.posted");
    }
    let row = output.take().pop().unwrap();
    assert!(!row.context.contains_key("trace_id"));
    assert_eq!(row.context.get("post_id"), Some("P42"));
    assert_eq!(row.context.get("user_id"), Some("U7"));
    assert_eq!(write(Context::current()), incoming);
}

#[tokio::test]
async fn replacing_context_in_a_snapshot_preserves_its_trace_emitter_and_external_keys() {
    static TENANT: Key<&str> = Key::new();

    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let base = Protocols::default().receive(
        &Scope::current().with(app).with(TENANT.value("request")),
        |name| match name {
            "baggage" => Some("project_id=P7;local".as_bytes()),
            "traceparent" => Some(parent.as_bytes()),
            _ => None,
        },
    );
    let fields = Context::from_scope(&base).with("file_id", "F42");
    let task = base.with(fields);
    assert_eq!(Context::from_scope(&base).get("file_id"), None);
    assert!(Context::from_scope(&base.with(Context::default())).is_empty());
    tokio::spawn(
        async move {
            tokio::task::yield_now().await;
            assert_eq!(TENANT.get(), Some("request"));
            let scope = Scope::current();
            let headers = Protocols::default().inject(&scope, |_| None);
            assert!(
                headers
                    .iter()
                    .any(|(key, value)| *key == "traceparent" && value == parent)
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
    assert_eq!(write(record.context), "project_id=P7;local,file_id=F42");
}
