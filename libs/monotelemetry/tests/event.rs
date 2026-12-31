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

use std::borrow::Cow;

use monotelemetry::Emitter;
use monotelemetry::ScopedExt;
use monotelemetry::event;
use monotelemetry::event::Body;
use monotelemetry::event::ValueRef;
use monotelemetry::sink::FilterSink;
use monotelemetry::sink::MapSink;
use monotelemetry_test::Recorder;
use serde::Serialize;
use serde_json::json;

#[tokio::test]
async fn repeated_fields_evaluate_in_order_and_only_the_last_value_is_recorded() {
    let records = Recorder::default();
    let app = Emitter::builder().sink(records.clone()).build();
    tokio::spawn(
        async {
            let mut order = Vec::new();
            let mut step = |id: u64| {
                order.push(id);
                id
            };
            let label = String::from("file");
            event!(
                "upload",
                attempt = step(1),
                label = &label,
                items = (
                    [json!({"type": step(2), "type": step(3), "parts": [false, [{"k": 2}]]})],
                    [async {
                        tokio::task::yield_now().await;
                        42
                    }
                    .await],
                ),
                "attem\u{70}t" = step(4),
            );
            assert_eq!(label, "file");
            assert_eq!(order, [1, 2, 3, 4]);
        }
        .in_scope(app.scope()),
    )
    .await
    .unwrap();
    let events = records.take();
    let body = &events[0].body;
    assert_eq!(
        body.iter().map(|(key, _)| key).collect::<Vec<_>>(),
        ["label", "items", "attempt"]
    );
    assert_eq!(body["attempt"], 4);
    assert_eq!(
        body["items"],
        json!([[{"type":3,"parts":[false,[{"k":2}]]}],[42]])
    );
    assert_eq!(
        serde_json::to_string(body)
            .unwrap()
            .matches("\"attempt\"")
            .count(),
        1
    );
}

#[test]
fn capture_moves_strings_and_json_and_borrows_serializable_objects() {
    #[derive(Serialize)]
    struct Stats {
        rows: u64,
    }
    let records = Recorder::default();
    let app = Emitter::builder().sink(records.clone()).build();
    let name = String::from("orders");
    let buffer = name.as_ptr();
    let mut path = String::from("uploads/42");
    let stats = Stats { rows: 7 };
    let plan = json!({"steps": ["scan", "limit"]});
    let steps = plan["steps"].as_array().unwrap().as_ptr();
    event!(app, "query", name, path = &path, stats, plan);
    path.clear();

    let body = records.take().pop().unwrap().body;
    assert_eq!(body["name"].as_str().unwrap().as_ptr(), buffer);
    assert_eq!(body["plan"]["steps"].as_array().unwrap().as_ptr(), steps);
    assert_eq!(
        json!(body),
        json!({"name": "orders", "path": "uploads/42", "stats": {"rows": stats.rows}, "plan": {"steps": ["scan", "limit"]}})
    );
}

#[test]
fn filters_and_queued_outputs_share_the_same_field_model() {
    let original = Recorder::default();
    let edited = Recorder::default();
    let app = Emitter::builder()
        .source("service", "uploads")
        .sink(MapSink::new(edited.clone(), |mut event| {
            *event.body.get_mut("path").unwrap() = "redacted".into();
            event
        }))
        .sink(FilterSink::by_event(original.clone(), |event| {
            event.body.get("path").and_then(ValueRef::as_str) == Some("uploads/42")
        }))
        .build();
    let mut path = String::from("uploads/42");
    {
        let _guard = app.scope().with("tenant", "acme").enter();
        event!("upload", path = &path, label = path.as_str());
    }
    path.clear();
    let event = original.take().pop().unwrap();
    assert_eq!(event.context.get("tenant"), Some("acme"));
    let mut keys = Vec::new();
    for (key, value) in event
        .body
        .iter()
        .chain(event.source.iter())
        .chain(event.context.iter().map(|(key, value)| (key, value.into())))
    {
        let ValueRef::Str(text) = value else {
            panic!("unexpected value for {key}")
        };
        let queued: Cow<'static, str> = text.into();
        assert_eq!(queued, text.as_str(), "{key}");
        if matches!(key, "component" | "code_location") {
            assert!(matches!(queued, Cow::Borrowed(_)), "{key}");
            assert_eq!(queued.as_ptr(), text.as_ptr(), "{key}");
            assert_eq!(event.source.get(key), Some(value));
        } else {
            assert!(matches!(queued, Cow::Owned(_)), "{key}");
        }
        keys.push(key);
    }
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "code_location",
            "component",
            "label",
            "path",
            "service",
            "tenant"
        ]
    );
    assert_eq!(event.body.get("path").unwrap(), "uploads/42");
    assert_eq!(edited.take()[0].body["path"], "redacted");
}

#[test]
fn source_edits_cover_configured_and_automatic_fields_once_per_event() {
    let records = Recorder::default();
    let app = Emitter::builder()
        .source("service", "uploads")
        .sink(records.clone())
        .build();
    event!(app, "file.uploaded");
    let original = records.take().pop().unwrap().source;
    let mut source = original.clone();
    assert!(source.get_mut("missing").is_none());
    *source.get_mut("component").unwrap() = 0.into();
    *source.get_mut("service").unwrap() = 1.into();
    for value in source.values_mut() {
        *value = json!([value]);
    }
    let location = original.get("code_location").unwrap().as_str().unwrap();
    assert_eq!(source.len(), 3);
    assert_eq!(
        json!(source),
        json!({
            "component": [0], "service": [1], "code_location": [location]
        })
    );
    assert_eq!(source.remove("component"), Some(json!([0])));
    assert!(!source.contains_key("component"));
    assert_eq!(original.get("component").unwrap(), module_path!());
    assert_eq!(original.get("service").unwrap(), "uploads");
    event!(app, "file.indexed");
    assert_eq!(records.take()[0].source.get("service").unwrap(), "uploads");
}

#[test]
fn name_filter_uses_the_event_name_before_evaluating_body_fields() {
    let records = Recorder::default();
    let app = Emitter::builder()
        .sink(FilterSink::by_name(records.clone(), |name| {
            name == "cache.miss"
        }))
        .build();
    let scope = app.scope().with("file_id", "F42");
    let _guard = scope.enter();
    let mut evaluated = false;
    event!(
        "cache.hit",
        name = {
            evaluated = true;
            "cache.miss"
        }
    );
    event!("cache.miss", name = "miss");
    event!(app, "cache.miss", cache = "memory");
    scope.emit("cache.miss", Body::default);

    assert!(!evaluated);
    let events = records.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].body["name"], "miss");
    assert_eq!(events[1].body["cache"], "memory");
    for event in events {
        assert_eq!(event.name, "cache.miss");
        assert_eq!(event.context.get("file_id"), Some("F42"));
    }
}
