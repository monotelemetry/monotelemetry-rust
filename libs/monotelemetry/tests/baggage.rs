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

use ::baggage::propagation;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry_test::Recorder;
use scopes::Key;

fn read(header: &str) -> Context {
    let request = propagation::receive(&Scope::new(), |name| {
        (name == "baggage").then_some(header.as_bytes())
    });
    Context::from(&request)
}

#[test]
fn global_emitter_does_not_capture_the_installing_threads_context() {
    let log = Recorder::default();
    let app = Emitter::builder().sink(log.clone()).build();
    let request = read("user_id=U7;origin=edge;flag");
    {
        let _guard = Scope::bind(request.clone());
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
fn binding_fields_leaves_live_keys_and_emitters_independent() {
    static TENANT: Key<&str> = Key::new();

    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    let _app = Scope::bind(app);
    let _tenant = Scope::bind(TENANT.value("outer"));
    let inner = Scope::bind(TENANT.value("inner"));
    let other = Emitter::default();
    let route = Scope::bind(other);
    let fields = Scope::bind(Context::current().with("file_id", "F42"));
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
