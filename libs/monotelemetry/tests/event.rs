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

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::OnceLock;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::event;
use monotelemetry::event::Body;
use monotelemetry::event::Value;
use monotelemetry::sink::FilterSink;
use monotelemetry::sink::MapSink;
use monotelemetry_core::dispatch;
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
        .bind(app),
    )
    .await
    .unwrap();
    let events = records.take();
    let body = &events[0].body;
    assert_eq!(
        body.iter().map(|(key, _)| key).collect::<Vec<_>>(),
        ["label", "items", "attempt"]
    );
    assert_eq!(body.get("attempt").unwrap(), 4);
    assert_eq!(
        serde_json::json!(body.get("items").unwrap()),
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
fn repeated_fields_match_body_construction_after_removal() {
    let records = Recorder::default();
    let app = Emitter::builder().sink(records.clone()).build();
    event!(
        app,
        "upload",
        attempt = 1,
        size = 42,
        ok = true,
        part = 3,
        total = 4,
        attempt = 2
    );
    let mut body = records.take().pop().unwrap().body;
    assert_eq!(body.remove("attempt"), Some(2.into()));
    assert_eq!(
        body,
        Body::from_iter([
            ("size", 42.into()),
            ("ok", true.into()),
            ("part", 3.into()),
            ("total", 4.into()),
        ])
    );
}

#[test]
fn capture_borrows_inputs_and_owns_the_recorded_values() {
    #[derive(Serialize)]
    struct Stats {
        rows: u64,
    }
    let records = Recorder::default();
    let app = Emitter::builder().sink(records.clone()).build();
    let mut name = String::from("orders");
    let mut path = String::from("uploads/42");
    let stats = Stats { rows: 7 };
    let mut plan = json!({"steps": ["scan", "limit"]});
    event!(app, "query", name, path, stats, plan);
    name.clear();
    path.clear();
    plan["steps"][0] = json!("deleted");

    let body = records.take().pop().unwrap().body;
    assert_eq!(
        json!(body),
        json!({"name": "orders", "path": "uploads/42", "stats": {"rows": stats.rows}, "plan": {"steps": ["scan", "limit"]}})
    );
}

#[test]
fn capture_preserves_enum_shapes_map_keys_and_numeric_limits() {
    #[derive(Serialize)]
    enum Operation {
        Read,
        Write(u64),
        Copy(String, String),
        Delete { id: i64 },
    }

    let ops = BTreeMap::from([
        (1, Operation::Read),
        (2, Operation::Write(u64::MAX)),
        (3, Operation::Copy("a".into(), "b".into())),
        (4, Operation::Delete { id: i64::MIN }),
    ]);
    let records = Recorder::default();
    let app = Emitter::builder()
        .source("ops", &ops)
        .sink(records.clone())
        .build();
    event!(
        app,
        "ops",
        ops,
        max = i128::from(u64::MAX),
        invalid = u128::MAX,
        nan = f64::NAN
    );
    let mut e = records.take().pop().unwrap();
    let captured = e.body.get_mut("ops").unwrap();
    let raw = serde_json::value::to_raw_value(&ops).unwrap();
    assert_eq!(event::capture(&raw), *captured);
    assert_eq!(json!(captured), json!(ops));
    assert_eq!(e.source.get("ops"), Some(&*captured));
    let copy = captured.get_mut("3").unwrap().get_mut("Copy").unwrap();
    copy.as_array_mut().unwrap()[0] = "redacted".into();
    assert_eq!(captured["3"]["Copy"][0], "redacted");
    assert_eq!(e.source.get("ops").unwrap()["3"]["Copy"][0], "a");
    assert_eq!(e.body.get("max").unwrap().as_u64(), Some(u64::MAX));
    assert_eq!(e.body.get("invalid"), Some(&Value::Null));
    assert_eq!(e.body.get("nan"), Some(&Value::Null));
}

#[test]
fn capture_rejects_composite_map_keys() {
    let entries = BTreeMap::from([((1, 2), true)]);
    assert_eq!(event::capture(&entries), Value::Null);
}

#[test]
fn nested_object_edits_keep_other_fields_and_outputs_intact() {
    let original = Recorder::default();
    let edited = Recorder::default();
    let app = Emitter::builder()
        .sink(MapSink::new(edited.clone(), |mut event| {
            let headers = event
                .body
                .get_mut("request")
                .unwrap()
                .get_mut("headers")
                .unwrap()
                .as_object_mut()
                .unwrap();
            assert_eq!(headers.remove("authorization"), Some("secret".into()));
            assert_eq!(headers.insert("region", "eu".into()), Some(Value::Null));
            assert_eq!(headers.insert(String::from("cached"), true.into()), None);
            assert_eq!(headers.get("region").unwrap(), "eu");
            assert_eq!(headers.remove("authorization"), None);
            event
        }))
        .sink(original.clone())
        .build();
    let request =
        json!({"headers": {"authorization": "secret", "region": null, "accept": ["text/plain"]}});
    event!(app, "request", request);
    assert_eq!(json!(original.take()[0].body.get("request")), request);
    let output = edited.take();
    let headers = &output[0].body.get("request").unwrap()["headers"];
    assert_eq!(
        json!(headers),
        json!({"accept": ["text/plain"], "cached": true, "region": "eu"})
    );
}

#[test]
fn object_edits_preserve_the_value_kind() {
    let mut value: Value = [("old", Value::Null)].into_iter().collect();
    let object = value.as_object_mut().unwrap();
    assert_eq!(object.remove("old"), Some(Value::Null));
    assert_eq!(json!(object), json!({}));
    assert_eq!(object.insert("new", 1.into()), None);
    assert_eq!(object.get("new"), Some(&1.into()));

    for mut original in [Value::Null, "text".into(), vec![Value::Null].into()] {
        assert!(original.as_object_mut().is_none());
    }
}

#[test]
fn explicit_emitter_selects_one_event_without_rebinding_the_ambient_scope() {
    let request = Recorder::default();
    let audit = Recorder::default();
    let saved = Arc::new(OnceLock::new());
    let snapshot = saved.clone();
    let app = Emitter::builder().sink(request.clone()).build();
    let target = Emitter::builder()
        .sink(MapSink::new(audit.clone(), move |e| {
            assert!(snapshot.set(Scope::current()).is_ok());
            e
        }))
        .build();
    {
        let _emitter = Scope::bind(app);
        let _guard = Scope::bind(Context::current().with("request_id", "R1"));
        event!(target, "audit", status = 200);
    }
    let _scope = saved.get().unwrap().enter();
    event!("later");
    let audited = audit.take();
    let regular = request.take();
    assert_eq!(audited.len(), 1);
    assert_eq!(regular.len(), 1);
    assert_eq!(audited[0].context.get("request_id"), Some("R1"));
    assert_eq!(regular[0].context, audited[0].context);
    assert_eq!(regular[0].name, "later");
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
            event.body.get("path").and_then(Value::as_str) == Some("uploads/42")
        }))
        .build();
    let mut path = String::from("uploads/42");
    {
        let _emitter = Scope::bind(app);
        let _guard = Scope::bind(Context::current().with("tenant", "acme"));
        event!("upload", path = &path, label = path.as_str());
    }
    path.clear();
    let event = original.take().pop().unwrap();
    assert_eq!(event.context.get("tenant"), Some("acme"));
    let mut keys = Vec::new();
    for (key, value) in event.body.iter().chain(event.source.iter()) {
        assert!(value.as_str().is_some(), "{key}");
        keys.push(key);
    }
    keys.extend(event.context.iter().map(|(key, _)| key));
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
    assert_eq!(edited.take()[0].body.get("path").unwrap(), "redacted");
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
    for (_, value) in source.iter_mut() {
        *value = vec![value.clone()].into();
    }
    let location = original.get("code_location").unwrap().as_str().unwrap();
    assert_eq!(source.len(), 3);
    assert_eq!(
        json!(source),
        json!({
            "component": [0], "service": [1], "code_location": [location]
        })
    );
    assert_eq!(source.remove("component"), Some(vec![0.into()].into()));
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
    let scope = Scope::current()
        .with(app.clone())
        .with(Context::current().with("file_id", "F42"));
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
    dispatch::prepare("cache.miss")
        .unwrap()
        .emit(|_, _| Body::default());

    assert!(!evaluated);
    let events = records.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].body.get("name").unwrap(), "miss");
    assert_eq!(events[1].body.get("cache").unwrap(), "memory");
    for event in events {
        assert_eq!(event.name, "cache.miss");
        assert_eq!(event.context.get("file_id"), Some("F42"));
    }
}

#[test]
fn filtering_nested_items_is_local_to_one_sink_in_either_order() {
    for sanitized_first in [true, false] {
        let archive = Recorder::default();
        let public = Recorder::default();
        let scrub = MapSink::new(public.clone(), |mut event| {
            if let Some(Value::Array(items)) = event.body.get_mut("items") {
                items.retain_mut(|value| {
                    let Value::Object(fields) = value else {
                        return false;
                    };
                    if fields.get("visibility").and_then(Value::as_str) != Some("public") {
                        return false;
                    }
                    fields.retain(|key, _| key == "id");
                    true
                });
            } else {
                event.body.remove("items");
            }
            event
        });
        let builder = Emitter::builder();
        let app = if sanitized_first {
            builder.sink(scrub).sink(archive.clone()).build()
        } else {
            builder.sink(archive.clone()).sink(scrub).build()
        };
        let items = json!([
            {"visibility": "private", "id": 1},
            {"visibility": "public", "id": 4, "token": "sensitive"},
            {"id": 2},
            null,
            {"visibility": false, "id": 6},
            {"visibility": "public", "id": 3},
            {"visibility": "private", "id": 7}
        ]);
        event!(app, "listed", items);
        event!(
            app,
            "listed",
            items = [json!({"visibility": "private", "id": 1})]
        );
        event!(app, "listed", items = "invalid");
        let events = public.take();
        assert_eq!(
            json!(events[0].body.get("items")),
            json!([{"id": 4}, {"id": 3}])
        );
        assert_eq!(json!(events[1].body.get("items")), json!([]));
        assert_eq!(events[2].body.get("items"), None);
        let events = archive.take();
        assert_eq!(json!(events[0].body.get("items")), items);
        assert_eq!(
            json!(events[1].body.get("items")),
            json!([{"visibility": "private", "id": 1}])
        );
        assert_eq!(events[2].body.get("items").unwrap(), "invalid");
    }
}

#[test]
fn redaction_covers_all_fields_without_editing_shared_snapshots() {
    let output = Recorder::default();
    let app = Emitter::builder()
        .source("region", "eu")
        .source("api_token", "secret")
        .sink(output.clone())
        .build();
    let _emitter = Scope::bind(app);
    let _guard = Scope::bind(
        Context::current()
            .with("tenant", "acme")
            .with("token", "auth"),
    );
    event!("upload", user_token = "secret", pages = 3);
    let original = output.take().pop().unwrap();
    let mut row = original.clone();
    row.body.retain(|key, _| !key.ends_with("_token"));
    row.source.retain(|key, value| {
        if key == "component" {
            *value = "hidden".into();
        }
        !key.ends_with("_token") && key != "code_location"
    });
    row.context.retain(|key, _| key != "token");
    assert_eq!(json!(row.body), json!({"pages":3}));
    assert_eq!(
        json!(row.source),
        json!({"component":"hidden","region":"eu"})
    );
    assert_eq!(json!(row.context), json!({"tenant":"acme"}));
    assert_eq!(original.source.len(), 4);
    assert_eq!(original.body.len(), 2);
    assert_eq!(Context::current().get("token"), Some("auth"));
}
