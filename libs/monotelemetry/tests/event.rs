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
use monotelemetry::Fields;
use monotelemetry::FilterSink;
use monotelemetry::ScopedExt;
use monotelemetry::event;
use monotelemetry_test::Recorder;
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
            event!("upload",
                attempt = step(1),
                label,
                items = [
                    [{r#type: step(2), "type": step(3), parts: [false, [{k: 1, k: 2}]]}],
                    [async { tokio::task::yield_now().await; 42 }.await],
                ],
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
fn array_items_do_not_consume_the_callers_macro_recursion_limit() {
    let records = Recorder::default();
    let app = Emitter::builder().sink(records.clone()).build();
    event!(app, "batch", items = [
        {id: 1, value: 1}, {id: 2, value: 2}, {id: 3, value: 3},
        {id: 4, value: 4}, {id: 5, value: 5}, {id: 6, value: 6},
        {id: 7, value: 7}, {id: 8, value: 8}, {id: 9, value: 9},
        {id: 10, value: 10}, {id: 11, value: 11}, {id: 12, value: 12},
        {id: 13, value: 13}, {id: 14, value: 14}, {id: 15, value: 15},
        {id: 16, value: 16}, {id: 17, value: 17}, {id: 18, value: 18},
    ]);
    let events = records.take();
    let items = events[0].body["items"].as_array().unwrap();
    assert_eq!(items.len(), 18);
    assert_eq!(items[17], json!({"id":18, "value":18}));
}

#[test]
fn runtime_names_select_sinks_before_body_evaluation() {
    let records = Recorder::default();
    let app = Emitter::builder()
        .sink(FilterSink::by_name(records.clone(), |name| {
            name == "cache.miss"
        }))
        .build();
    let scope = app.scope().with("file_id", "F42");
    let _guard = scope.enter();
    let mut seen = Vec::new();
    for result in ["hit", "miss"] {
        event!(name: format!("cache.{result}"), name = { seen.push(result); result });
    }
    event!(app, name: String::from("cache.miss"), cache = "memory");
    scope.emit(String::from("cache.miss"), Fields::default());

    assert_eq!(seen, ["miss"]);
    let events = records.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].body["name"], "miss");
    assert_eq!(events[1].body["cache"], "memory");
    for event in events {
        assert_eq!(event.name, "cache.miss");
        assert_eq!(event.context.get("file_id"), Some("F42"));
    }
}
