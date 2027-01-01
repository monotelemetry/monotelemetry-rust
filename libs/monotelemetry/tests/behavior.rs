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

use std::cell::Cell;
use std::future::pending;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use jiff::Timestamp;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::Sink;
use monotelemetry::event::Body;
use monotelemetry::event::Value as Field;
use monotelemetry::sink::Drain;
use monotelemetry::sink::FilterSink;
use monotelemetry::sink::JsonSink;
use monotelemetry::sink::MapSink;
use monotelemetry::sink::TerminalSink;
use monotelemetry::sink::suppress;
use monotelemetry_core::dispatch;
use monotelemetry_test::Recorder;
use serde::Serialize;
use serde::ser::SerializeSeq as _;
use serde_json::Value;
use tokio::sync::oneshot;

#[derive(Default)]
struct Capture(Mutex<Vec<Value>>);

impl Sink for Capture {
    fn emit(&self, event: Event) {
        let value = serde_json::to_value(event).unwrap();
        self.0.lock().unwrap().push(value);
    }
}

#[test]
fn typed_domain_fields_serialize_without_a_severity() {
    let memory = Recorder::default();
    let output = Output::default();
    let emitter = Emitter::builder()
        .sink(memory.clone())
        .sink(JsonSink::new(output.clone()))
        .build();
    let stage = 42;
    {
        let _emitter = emitter.bind();
        monotelemetry::event!("player.advanced", stage);
        monotelemetry::event!("db.retry", attempt = 2);
        monotelemetry::event!("account.changed", tier = "enterprise");
        monotelemetry::event!(
            "plan.changed",
            tier = serde_json::json!({"old": 2, "new": 3})
        );
        monotelemetry::event!("order.paid");
    }
    let events = memory.take();
    assert_eq!(events.len(), 5);
    assert_eq!(events[0].body.get("stage").unwrap(), 42);
    assert_eq!(events[1].body.get("attempt").unwrap(), 2);
    assert_eq!(events[2].body.get("tier").unwrap(), "enterprise");
    assert_eq!(
        serde_json::json!(events[3].body.get("tier").unwrap()),
        serde_json::json!({"old":2, "new":3})
    );
    assert!(events[4].body.is_empty());

    let bytes = output.0.lock().unwrap();
    let lines: Vec<_> = serde_json::Deserializer::from_slice(&bytes)
        .into_iter::<Value>()
        .map(Result::unwrap)
        .collect();
    assert_eq!(lines.len(), events.len());
    for (event, line) in events.iter().zip(lines) {
        assert_eq!(
            line["time"]
                .as_str()
                .unwrap()
                .parse::<Timestamp>()
                .unwrap()
                .as_nanosecond(),
            i128::from(event.time)
        );
        assert!(line.get("level").is_none());
        assert_eq!(serde_json::to_value(event).unwrap(), line);
    }
}

#[test]
fn emitter_binding_tracks_live_context_while_a_snapshot_keeps_its_own() {
    let events = Recorder::default();
    let app = Emitter::builder()
        .source("service", "app")
        .sink(events.clone())
        .build();
    let audit = Emitter::builder()
        .source("service", "audit")
        .sink(events.clone())
        .build();

    let base = app.bind();
    let request = Context::current().with("user_id", "U7").bind();
    let saved = Scope::current();
    let local = audit.bind();
    monotelemetry::event!("bound");
    drop(request);
    monotelemetry::event!("released");
    {
        let _guard = saved.enter();
        drop(base);
        monotelemetry::event!("restored");
    }
    monotelemetry::event!("resumed");
    drop(local);
    monotelemetry::event!("after.unbind");
    assert!(Context::current().is_empty());

    let events = events.take();
    assert_eq!(events.len(), 4);
    for (event, (service, user)) in events.iter().zip([
        ("audit", Some("U7")),
        ("audit", None),
        ("app", Some("U7")),
        ("audit", None),
    ]) {
        assert_eq!(event.source.get("service").unwrap(), service);
        assert_eq!(event.context.get("user_id"), user);
    }
}

#[test]
fn filtering_and_fanout() {
    let finished = Arc::new(Capture::default());
    let storage = Arc::new(Capture::default());
    let all = Arc::new(Capture::default());
    let emitter = Emitter::builder()
        .sink(FilterSink::by_name(finished.clone(), |name| {
            name == "query.finished"
        }))
        .sink(FilterSink::by_name(storage.clone(), |name| {
            name.starts_with("storage.")
        }))
        .sink(FilterSink::by_name(all.clone(), |name| {
            name != "query.plan"
        }))
        .build();

    let count = Cell::new(0);
    let evaluate = || {
        count.set(count.get() + 1);
        count.get()
    };
    monotelemetry::event!("no.context", n = evaluate());
    {
        let _emitter = emitter.bind();
        monotelemetry::event!("query.plan", cost = evaluate(), n = evaluate());
        assert_eq!(count.get(), 0);
        let outcome = String::from("failed");
        let stats = serde_json::json!({"rows": 7, "buckets": [2, 5]});
        monotelemetry::event!(
            "query.finished",
            outcome = &outcome,
            stats,
            n = evaluate(),
            route = "/query/{id}"
        );
        assert_eq!(count.get(), 1);
        monotelemetry::event!("query.explain", message = format!("outcome={outcome}"));
        monotelemetry::event!("storage.retry", reason = "timeout", n = evaluate());
        assert_eq!(count.get(), 2);
    }
    let finished = finished.0.lock().unwrap();
    let storage = storage.0.lock().unwrap();
    let all = all.0.lock().unwrap();
    assert_eq!((finished.len(), storage.len(), all.len()), (1, 1, 3));
    assert_eq!(finished[0], all[0]);
    assert_eq!(storage[0], all[2]);
    assert!(finished[0].get("level").is_none());
    assert_eq!(finished[0]["body"]["route"], "/query/{id}");
    assert_eq!(finished[0]["body"]["stats"]["buckets"][1], 5);
    assert_eq!(storage[0]["body"]["reason"], "timeout");
    assert_eq!(all[1]["body"]["message"], "outcome=failed");
}

#[test]
fn event_filters_run_once_after_name_selection() {
    let inspected = Recorder::default();
    let kept = Recorder::default();
    let seen = inspected.clone();
    let scope = Emitter::builder()
        .source("service", "db")
        .sink(FilterSink::by_event(
            FilterSink::by_name(kept.clone(), |name| name == "query"),
            move |event| {
                seen.emit(event.clone());
                event.source.get("service").is_some_and(|v| v == "db")
                    && event.context.get("tenant") == Some("acme")
                    && matches!(
                        event.body.get("status").and_then(|v| v.as_str()),
                        Some("slow")
                    )
            },
        ))
        .build()
        .scope();
    let mut evaluated = false;
    {
        let _scope = Context::from(&scope)
            .with("tenant", "acme")
            .attach(&scope)
            .enter();
        monotelemetry::event!(
            "plan",
            value = {
                evaluated = true;
                1
            }
        );
        monotelemetry::event!("query", status = "slow");
        monotelemetry::event!("query", status = "fast");
    }
    {
        let _scope = scope.enter();
        monotelemetry::event!("query", status = "slow");
    }
    assert!(!evaluated);
    let events = inspected.take();
    assert_eq!(events.len(), 3);
    assert_eq!(kept.take(), events[..1]);
}

#[test]
fn both_filters_apply_to_direct_emissions() {
    let left = Recorder::default();
    let right = Recorder::default();
    let included = |name: &str| name == "included";
    let acme_request = |event: &Event| event.context.get("tenant") == Some("acme");
    let a = FilterSink::by_name(FilterSink::by_event(left.clone(), acme_request), included);
    let b = FilterSink::by_event(FilterSink::by_name(right.clone(), included), acme_request);
    let baggage = Context::default();
    let acme = Context::default().with("tenant", "acme");
    for (name, context) in [
        ("ignored", &acme),
        ("included", &baggage),
        ("included", &acme),
    ] {
        let event = Event {
            time: 0,
            name: name.into(),
            source: Default::default(),
            context: context.clone(),
            body: Default::default(),
        };
        a.emit(event.clone());
        b.emit(event);
    }
    let events = left.take();
    assert_eq!(events, right.take());
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "included");
    assert_eq!(events[0].context, acme);
}

#[test]
fn sink_combinators_preserve_early_filtering_and_independent_routes() {
    let left = Recorder::default();
    let right = Recorder::default();
    let never = Recorder::default();
    let inspected = never.clone();
    let left_route: Arc<dyn Sink> =
        Arc::new(FilterSink::by_name(left.clone(), |name| name == "left"));
    let right_route: Box<dyn Sink> =
        Box::new(FilterSink::by_name(right.clone(), |name| name == "right"));
    let ctx = Emitter::builder()
        .sink(left_route)
        .sink(right_route)
        .sink(FilterSink::by_event(
            FilterSink::by_name(never.clone(), |_| false),
            move |event| {
                inspected.emit(event.clone());
                true
            },
        ))
        .build()
        .scope();
    let mut evaluations = 0;
    {
        let _scope = ctx.enter();
        let mut evaluate = || {
            evaluations += 1;
            evaluations
        };
        monotelemetry::event!("neither", value = evaluate());
        monotelemetry::event!("left", value = evaluate());
        monotelemetry::event!("right", value = evaluate());
    }
    assert_eq!(evaluations, 2);
    let left = left.take();
    let right = right.take();
    assert_eq!(left.len(), 1);
    assert_eq!(right.len(), 1);
    assert_eq!(left[0].name, "left");
    assert_eq!(right[0].name, "right");
    assert_eq!(right[0].body.get("value").unwrap(), 2);
    assert!(never.take().is_empty());
}

#[test]
#[should_panic(expected = "application")]
fn field_expression_panics_reach_the_caller() {
    let emitter = Emitter::builder().sink(Recorder::default()).build();
    let evaluate = || -> u64 { panic!("application") };
    monotelemetry::event!(emitter, "measurement", value = evaluate());
}

#[test]
#[should_panic(expected = "sink delivery")]
fn sink_panics_reach_the_caller() {
    struct Broken;

    impl Sink for Broken {
        fn emit(&self, _: Event) {
            panic!("sink delivery");
        }
    }

    let app = Emitter::builder().sink(Broken).build();
    monotelemetry::event!(app, "measurement");
}

#[test]
fn grouped_sinks_receive_all_matching_events() {
    let left = Recorder::default();
    let right = Recorder::default();
    let outputs: Vec<Box<dyn Sink>> = vec![Box::new(left.clone()), Box::new(right.clone())];
    let ctx = Emitter::builder()
        .sink(FilterSink::by_event(
            FilterSink::by_name(outputs, |name| name == "read"),
            |event| event.body.get("id").is_some(),
        ))
        .build()
        .scope();
    {
        let _scope = ctx.enter();
        monotelemetry::event!("read", id = 1);
        monotelemetry::event!("ignored", id = 2);
        monotelemetry::event!("read");
        monotelemetry::event!("read", id = 3);
    }
    let events = left.take();
    assert_eq!(events, right.take());
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].body.get("id").unwrap(), 1);
    assert_eq!(events[1].body.get("id").unwrap(), 3);
}

#[test]
fn suppression_keeps_context_and_restores_emission_after_nested_calls() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let request = Context::current()
        .with("tenant", "acme")
        .attach(&emitter.scope());
    {
        let _scope = request.enter();
        suppress(|| {
            assert_eq!(Context::current().get("tenant"), Some("acme"));
            suppress(|| monotelemetry::event!("nested"));
            monotelemetry::event!(emitter, "explicit");
            dispatch::emit(&request, "direct", Body::default);
            let mut evaluated = false;
            monotelemetry::event!(
                "suppressed",
                value = {
                    evaluated = true;
                    42
                }
            );
            assert!(!evaluated);
        });
        monotelemetry::event!("finished");
    }
    let events = memory.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "finished");
    assert_eq!(events[0].context.get("tenant"), Some("acme"));
}

#[test]
fn name_filters_suppress_recursive_events() {
    let memory = Recorder::default();
    let emitter = Emitter::builder()
        .sink(FilterSink::by_name(memory.clone(), |name| {
            {
                let _scope = Scope::current().enter();
                monotelemetry::event!("recursive");
            }
            name.starts_with("db.")
        }))
        .build();
    {
        let _emitter = emitter.bind();
        let ctx = Scope::current();
        dispatch::emit(&ctx, "ignored", Body::default);
        dispatch::emit(&ctx, "db.read", Body::default);
    }
    let events = memory.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "db.read");
}

#[test]
fn source_json_and_context_are_independent() {
    let raw: &serde_json::value::RawValue = serde_json::from_str(r#"{"count":42}"#).unwrap();
    let memory = Recorder::default();
    let key = String::from("cloud_region");
    let emitter = Emitter::builder()
        .source("service", "api")
        .source(key.as_str(), "us")
        .source("raw", raw)
        .source(
            "runtime",
            serde_json::json!({"pid":42, "options":[true,null,"v1"]}),
        )
        .sink(memory.clone())
        .build();
    let request = Context::current()
        .with("request_id", "abc")
        .attach(&emitter.scope());
    let local = Context::from(&request)
        .with(key.as_str(), "eu")
        .attach(&request);
    drop(key);
    let _scope = local.enter();
    let line = line!() + 1;
    monotelemetry::event!("query.started", data = [raw]);
    let event = memory.take().pop().unwrap();
    let source = serde_json::json!({
        "cloud_region":"us",
        "raw": {"count":42},
        "service":"api",
        "component":module_path!(),
        "code_location":format!("{}:{line}", file!()),
        "runtime":{"pid":42, "options":[true,null,"v1"]}
    });
    let context = Context::default()
        .with("request_id", "abc")
        .with("cloud_region", "eu");
    assert_eq!(
        serde_json::json!(event.body.get("data").unwrap()),
        serde_json::json!([{"count":42}])
    );
    assert_eq!(serde_json::to_value(event.source).unwrap(), source);
    assert_eq!(event.context, context);
    assert_eq!(Context::from(&request).get("cloud_region"), None);
    assert_eq!(
        event.context.iter().collect::<Vec<_>>(),
        [("request_id", "abc"), ("cloud_region", "eu")]
    );
}

#[test]
fn source_keys_include_automatic_fields_and_respect_redaction() {
    let memory = Recorder::default();
    let app = Emitter::builder().sink(memory.clone()).build();
    let line = line!() + 1;
    monotelemetry::event!(app, "query");
    let source = memory.take().pop().unwrap().source;
    let location = format!("{}:{line}", file!());
    assert_eq!(source.get("component").unwrap(), module_path!());
    assert_eq!(source.get("code_location").unwrap(), location.as_str());
    let mut edited = source.clone();
    assert_eq!(
        edited.insert("component", Field::Null),
        Some(module_path!().into())
    );
    assert_eq!(edited.remove("code_location"), Some(location.into()));
    assert_eq!(edited.get("component"), Some(&Field::Null));
    assert_eq!(edited.get("component").unwrap().as_str(), None);
    assert!(!edited.contains_key("code_location"));
    assert_eq!(
        edited.iter().collect::<Vec<_>>(),
        [("component", &Field::Null)]
    );
    assert_eq!(
        serde_json::to_value(edited).unwrap(),
        serde_json::json!({"component": null})
    );
    assert_eq!(source.get("component").unwrap(), module_path!());
}

#[test]
fn configured_source_fields_take_precedence_over_the_callsite() {
    let memory = Recorder::default();
    let scope = Emitter::builder()
        .source("service", "api")
        .source("code_location", "fallback.rs:1")
        .source("cloud_region", "us")
        .source("component", "fallback")
        .source("component", "later")
        .source("node", None::<u32>)
        .source("node", 12)
        .sink(memory.clone())
        .build()
        .scope();
    {
        let _scope = scope.enter();
        monotelemetry::event!(
            "query",
            source = "user",
            component = "cart",
            code_location = "east"
        );
        monotelemetry::event!("query");
        dispatch::emit(&scope, "query", Body::default);
    }
    let events = memory.take();
    let first = &events[0].source;
    assert_eq!(first.get("component").unwrap(), "later");
    assert_eq!(events[0].body.get("source").unwrap(), "user");
    assert_eq!(events[0].body.get("component").unwrap(), "cart");
    assert_eq!(events[0].body.get("code_location").unwrap(), "east");
    assert_eq!(first, &events[1].source);
    assert_eq!(first, &events[2].source);
    assert_eq!(
        events[2].source.get("code_location").unwrap(),
        "fallback.rs:1"
    );
    assert_eq!(events[2].source.get("component").unwrap(), "later");
    assert_eq!(first.iter().count(), 5);
    assert_eq!(first.get("node").unwrap().as_u64(), Some(12));
    assert_eq!(first.get("cloud_region").unwrap(), "us");
    assert_eq!(first.get("service").unwrap(), "api");

    let app = Emitter::builder()
        .source("component", None::<u32>)
        .source("code_location", "")
        .sink(memory.clone())
        .build();
    monotelemetry::event!(app, "query");
    let source = memory.take().pop().unwrap().source;
    assert_eq!(source.get("component"), Some(&Field::Null));
    assert_eq!(source.get("code_location").unwrap(), "");
    assert_eq!(source.iter().count(), 2);
}

#[test]
fn source_fields_are_independent_of_baggage_limits() {
    let memory = Recorder::default();
    let mut builder = Emitter::builder().source("code_location", "fallback");
    for i in 0..baggage::MAX_MEMBERS {
        builder = builder.source(format!("k{i}"), i);
    }
    let scope = builder.sink(memory.clone()).build().scope();
    {
        let _scope = scope.enter();
        monotelemetry::event!("full");
    }
    let event = memory.take().pop().unwrap();
    assert!(event.context.is_empty());
    let source = event.source;
    assert_eq!(source.iter().count(), baggage::MAX_MEMBERS + 2);
    assert_eq!(source.get("component").unwrap(), module_path!());
    assert_eq!(source.get("k1").unwrap().as_u64(), Some(1));
    assert_eq!(source.get("code_location").unwrap(), "fallback");
}

#[tokio::test]
async fn changing_the_emitter_preserves_the_current_request_and_restores_the_route() {
    let api = Recorder::default();
    let db = Recorder::default();
    let request = {
        let emitter = Emitter::builder()
            .source("service", "api")
            .sink(api.clone())
            .build();
        Context::current()
            .with("request", "r42")
            .attach(&emitter.scope())
    };
    let storage = Emitter::builder()
        .source("service", "db")
        .sink(db.clone())
        .build();
    async {
        let worker = storage.scope();
        assert_eq!(Context::from(&worker), Context::from(&request));
        async {
            tokio::task::yield_now().await;
            monotelemetry::event!("db.read");
        }
        .in_scope(Context::from(&worker).with("shard", "3").attach(&worker))
        .await;
        monotelemetry::event!("api.done");
    }
    .in_scope(request.clone())
    .await;
    let query = db.take().pop().unwrap();
    assert_eq!(query.source.get("service").unwrap(), "db");
    assert_eq!(query.context.get("request"), Some("r42"));
    assert_eq!(query.context.get("shard"), Some("3"));
    let response = api.take().pop().unwrap();
    assert_eq!(response.source.get("service").unwrap(), "api");
    assert_eq!(response.context, Context::from(&request));
    assert!(Context::from(&storage.scope()).is_empty());
}

#[test]
fn explicit_emitter_routes_one_event_and_preserves_the_current_context() {
    let audit_log = Recorder::default();
    let audit = Emitter::builder()
        .source("service", "audit")
        .sink(FilterSink::by_name(audit_log.clone(), |name| {
            name != "ignored"
        }))
        .build();
    monotelemetry::event!(audit, "startup");

    let local = Recorder::default();
    let request = {
        let emitter = Emitter::builder().sink(local.clone()).build();
        Context::current()
            .with("file_id", "F42")
            .attach(&emitter.scope())
    };
    let line = {
        let _scope = request.enter();
        let size_bytes = 4096;
        let mut evaluated = false;
        monotelemetry::event!(
            audit,
            "ignored",
            value = {
                evaluated = true;
                1
            }
        );
        assert!(!evaluated);
        let line = line!() + 1;
        monotelemetry::event!(audit, "file.uploaded", size_bytes, emitter = "client");
        monotelemetry::event!("file.indexed");
        line
    };

    let events = audit_log.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].name, "startup");
    assert!(events[0].context.is_empty());
    let upload = &events[1];
    assert_eq!(upload.name, "file.uploaded");
    assert_eq!(upload.context, Context::from(&request));
    assert_eq!(upload.source.get("service").unwrap(), "audit");
    assert_eq!(upload.source.get("component").unwrap(), module_path!());
    assert_eq!(
        upload.source.get("code_location").unwrap(),
        format!("{}:{line}", file!()).as_str()
    );
    assert_eq!(upload.body.get("size_bytes").unwrap(), 4096);
    assert_eq!(upload.body.get("emitter").unwrap(), "client");
    let events = local.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "file.indexed");
}

#[test]
fn emitter_scope_captures_context_even_without_a_parent_sink() {
    let events = Recorder::default();
    let worker = Emitter::builder().sink(events.clone()).build();
    let parent = Context::default()
        .with("user_id", "U7")
        .with("task_id", "T1")
        .attach(&Scope::default());
    let child = {
        let _scope = parent.enter();
        Context::current()
            .with("task_id", "T2")
            .attach(&worker.scope())
    };
    assert_eq!(Context::from(&parent).get("task_id"), Some("T1"));
    assert!(Context::current().is_empty());
    {
        let _scope = child.enter();
        monotelemetry::event!("task.started");
    }
    let event = events.take().pop().unwrap();
    assert_eq!(event.context.get("user_id"), Some("U7"));
    assert_eq!(event.context.get("task_id"), Some("T2"));
}

#[test]
fn switching_emitters_on_a_saved_scope_keeps_the_saved_ids() {
    let primary = Recorder::default();
    let local = Recorder::default();
    let app = Emitter::builder().sink(primary.clone()).build();
    let indexer = Emitter::builder().sink(local.clone()).build();
    let saved = {
        let _emitter = app.bind();
        let _file = Context::current().with("file_id", "F42").bind();
        Scope::current()
    };
    let _emitter = app.bind();
    let _next = Context::current().with("file_id", "F43").bind();
    {
        let _file = saved.enter();
        let _output = indexer.bind();
        monotelemetry::event!("file.indexed");
    }
    {
        let _file = saved.enter();
        monotelemetry::event!("file.saved");
    }
    monotelemetry::event!("file.uploaded");

    let indexed = local.take();
    let files = primary.take();
    assert_eq!(indexed.len(), 1);
    assert_eq!(files.len(), 2);
    assert_eq!(indexed[0].name, "file.indexed");
    assert_eq!(indexed[0].context.get("file_id"), Some("F42"));
    assert_eq!(files[0].context, indexed[0].context);
    assert_eq!(files[1].context.get("file_id"), Some("F43"));
}

#[test]
fn replacing_context_keeps_the_emitter_and_restores_request_fields() {
    let events = Recorder::default();
    let worker = Emitter::builder().sink(events.clone()).build();
    {
        let _emitter = worker.bind();
        let _scope = Context::current().with("request_id", "R1").bind();
        {
            let _scope = Context::default().attach(&worker.scope()).enter();
            monotelemetry::event!("tick");
        }
        monotelemetry::event!("request.finished");
    }
    let records = events.take();
    assert_eq!(records.len(), 2);
    assert!(records[0].context.is_empty());
    assert_eq!(records[1].context.get("request_id"), Some("R1"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bound_tasks_share_request_fields_and_keep_local_fields_separate() {
    let sink = Arc::new(Capture::default());
    let emitter = Emitter::builder()
        .source("service_instance_id", "worker-3")
        .sink(sink.clone())
        .build();
    let query = Context::current()
        .with("query_id", "q42")
        .attach(&emitter.scope());
    async {
        let mut tasks = Vec::new();
        for id in 0..16 {
            let context = Context::current()
                .with("fragment_id", id)
                .attach(&Scope::current());
            tasks.push(tokio::spawn(
                async move {
                    monotelemetry::event!(
                        "fragment.finished",
                        id,
                        result = async {
                            tokio::task::yield_now().await;
                            id + 1
                        }
                        .await,
                    );
                }
                .in_scope(context),
            ));
        }
        for task in tasks {
            task.await.unwrap();
        }
        tokio::spawn(async {
            monotelemetry::event!("detached.work");
        })
        .await
        .unwrap();
        monotelemetry::event!("query.finished");
    }
    .in_scope(query)
    .await;
    assert!(Context::current().get("query_id").is_none());
    let events = sink.0.lock().unwrap();
    assert_eq!(events.len(), 17);
    for event in &events[..16] {
        assert_eq!(event["source"]["service_instance_id"], "worker-3");
        assert_eq!(event["context"]["query_id"], "q42");
        assert_eq!(event["context"].as_object().unwrap().len(), 2);
        assert_eq!(
            event["body"]["result"],
            event["body"]["id"].as_u64().unwrap() + 1
        );
        assert_eq!(
            event["context"]["fragment_id"],
            event["body"]["id"].to_string()
        );
    }
    assert_eq!(events[16]["context"], serde_json::json!({"query_id":"q42"}));
}

#[tokio::test]
async fn cancellation_runs_cleanup_in_the_original_context() {
    struct OnDrop;
    impl Drop for OnDrop {
        fn drop(&mut self) {
            monotelemetry::event!("scan.cancelled");
        }
    }
    let sink = Arc::new(Capture::default());
    let emitter = Emitter::builder().sink(sink.clone()).build();
    let outer = Context::current()
        .with("query_id", "outer")
        .attach(&emitter.scope());
    let inner = Context::current()
        .with("query_id", "inner")
        .attach(&emitter.scope());
    async {
        let (started, ready) = oneshot::channel();
        let task = tokio::spawn(
            async move {
                let _guard = OnDrop;
                monotelemetry::event!("scan.started");
                started.send(()).unwrap();
                pending::<()>().await;
            }
            .in_scope(inner),
        );
        ready.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        monotelemetry::event!("outer.finished");
    }
    .in_scope(outer)
    .await;
    let events = sink.0.lock().unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0]["context"]["query_id"], "inner");
    assert_eq!(events[1]["name"], "scan.cancelled");
    assert_eq!(events[1]["context"]["query_id"], "inner");
    assert_eq!(events[2]["context"]["query_id"], "outer");
}

#[test]
fn nested_scopes_restore_context_and_suppress_sink_reentry() {
    struct Recursive(AtomicUsize);

    impl Sink for Recursive {
        fn emit(&self, event: Event) {
            if event.name != "recursive" {
                monotelemetry::event!("recursive", n = self.0.fetch_add(1, Ordering::Relaxed));
            }
        }
    }

    let memory = Recorder::default();
    let recursive = Arc::new(Recursive(AtomicUsize::new(0)));
    let outer = {
        let emitter = Emitter::builder()
            .sink(recursive.clone())
            .sink(memory.clone())
            .build();
        Context::current()
            .with("id", "outer")
            .attach(&emitter.scope())
    };
    {
        let _scope = outer.enter();
        let inner = Context::current()
            .with("id", "inner")
            .attach(&Scope::current());
        {
            let _scope = inner.enter();
            monotelemetry::event!("inner");
        }
        monotelemetry::event!("outer");
    }
    assert_eq!(recursive.0.load(Ordering::Relaxed), 0);
    let events = memory.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].context.get("id"), Some("inner"));
    assert_eq!(events[1].context.get("id"), Some("outer"));
    assert!(memory.take().is_empty());
}

#[derive(Default, Clone)]
struct Output(Arc<Mutex<Vec<u8>>>);

impl io::Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn json_sink_drains_a_buffered_writer_and_keeps_the_context_of_each_event() {
    let output = Output::default();
    let app = Emitter::builder()
        .sink(JsonSink::new(io::BufWriter::new(output.clone())))
        .build();
    {
        let _emitter = app.bind();
        let _guard = Context::current().with("file_id", "F42").bind();
        monotelemetry::event!("file.uploaded", label = "a\nb");
    }
    app.flush().await;
    let first = output.0.lock().unwrap().clone();
    assert!(first.ends_with(b"\n"));
    let event: Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(event["context"]["file_id"], "F42");
    assert_eq!(event["body"]["label"], "a\nb");

    monotelemetry::event!(app, "file.indexed");
    app.shutdown().await;
    let bytes = output.0.lock().unwrap();
    assert_eq!(bytes.iter().filter(|&&b| b == b'\n').count(), 2);
    let next: Value = serde_json::from_slice(&bytes[first.len()..]).unwrap();
    assert_eq!(next["name"], "file.indexed");
    assert_eq!(next["context"], serde_json::json!({}));
    assert_eq!(next["body"], serde_json::json!({}));
}

#[test]
#[cfg_attr(miri, ignore)]
fn json_write_failure_is_isolated_and_recoverable() {
    if std::env::var_os("MTEL_JSON_CHILD").is_none() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "json_write_failure_is_isolated_and_recoverable"])
            .env("MTEL_JSON_CHILD", "1")
            .output()
            .unwrap();
        let stderr = String::from_utf8(child.stderr).unwrap();
        assert!(child.status.success(), "{stderr}");
        assert_eq!(stderr.matches("JsonSink write failed").count(), 1);
        assert!(!stderr.contains("private"));
        return;
    }
    struct RecoveringWriter(usize, Output);
    impl io::Write for RecoveringWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            monotelemetry::event!("recursive.write");
            self.0 += 1;
            if self.0 < 3 {
                return Err(io::Error::other("private error"));
            }
            self.1.write(bytes)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let memory = Recorder::default();
    let output = Output::default();
    let app = Emitter::builder()
        .sink(JsonSink::new(RecoveringWriter(0, output.clone())))
        .sink(memory.clone())
        .build();
    let _guard = app.bind();
    for index in 0..3 {
        monotelemetry::event!("file.uploaded", index, label = "private field");
    }
    assert_eq!(memory.take().len(), 3);
    let event: Value = serde_json::from_slice(&output.0.lock().unwrap()).unwrap();
    assert_eq!(event["body"]["index"], 2);
}

#[test]
fn serialized_and_owned_events_preserve_the_same_types() {
    #[derive(Serialize)]
    struct Stats {
        rows: u64,
        buckets: [u32; 3],
    }

    struct Invalid;

    impl Serialize for Invalid {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut seq = serializer.serialize_seq(None)?;
            seq.serialize_element(&"partial")?;
            Err(serde::ser::Error::custom("interrupted"))
        }
    }

    let memory = Recorder::default();
    let output = Output::default();
    let emitter = Emitter::builder()
        .source("service", "local")
        .sink(JsonSink::new(output.clone()))
        .sink(memory.clone())
        .build();
    {
        let _emitter = emitter.bind();
        let _scope = Context::current().with("service", "peer").bind();
        let stats = Stats {
            rows: u64::MAX,
            buckets: [2, 3, 5],
        };
        let name = String::from("abc");
        monotelemetry::event!(
            "query.finished",
            stats,
            numbers = serde_json::json!([7, -2, 0.125, u64::MAX]),
            r#type = "read",
            name = &name,
            service = "body",
            label = format!("{name}\n")
        );
        assert_eq!(name, "abc");
        monotelemetry::event!("query.diagnostic", stats = Invalid, outcome = "failed");
    }
    let bytes = output.0.lock().unwrap();
    assert_eq!(bytes.iter().filter(|&&b| b == b'\n').count(), 2);
    assert!(
        !std::str::from_utf8(&bytes)
            .unwrap()
            .contains("$serde_json::")
    );
    let lines = serde_json::Deserializer::from_slice(&bytes)
        .into_iter::<Value>()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let records = memory.take();
    assert_eq!(Value::Array(lines), serde_json::to_value(&records).unwrap());
    let record = &records[0];
    assert_eq!(record.source.get("service").unwrap(), "local");
    assert_eq!(record.source.get("component").unwrap(), module_path!());
    assert_eq!(record.context.get("service"), Some("peer"));
    assert_eq!(record.body.get("service").unwrap(), "body");
    assert_eq!(record.body.get("stats").unwrap()["rows"], u64::MAX);
    assert_eq!(record.body.get("stats").unwrap()["buckets"][2], 5);
    assert_eq!(
        serde_json::json!(record.body.get("numbers").unwrap()),
        serde_json::json!([7, -2, 0.125, u64::MAX])
    );
    assert_eq!(record.body.get("type").unwrap(), "read");
    assert_eq!(record.body.get("label").unwrap(), "abc\n");
    assert_eq!(records[1].name, "query.diagnostic");
    assert_eq!(records[1].context, record.context);
    assert_eq!(records[1].body.get("stats").unwrap(), &Field::Null);
    assert_eq!(records[1].body.get("outcome").unwrap(), "failed");
}

#[test]
fn owned_fields_preserve_types_and_source_order() {
    struct Inspect;

    impl Sink for Inspect {
        fn emit(&self, event: Event) {
            let Some(http) = event.body.get("http") else {
                panic!("missing HTTP fields")
            };
            assert_eq!(http.get("status").unwrap().as_u64(), Some(201));
            assert_eq!(http.get("method").unwrap().as_str(), Some("GET"));
            assert_eq!(event.body.get("message").unwrap(), "read orders");
            assert_eq!(event.body.get("stats").unwrap()["rows"], 42);
            let Some(items) = event.body.get("items").and_then(Field::as_array) else {
                panic!("missing items")
            };
            let Some(item) = items.first() else {
                panic!("missing item")
            };
            assert_eq!(item.get("id").unwrap().as_u64(), Some(3));
            assert_eq!(items.get(1).unwrap().as_bool(), Some(false));
            assert_eq!(items.get(2), Some(&Field::Null));
        }
    }

    #[derive(Serialize)]
    struct Stats {
        rows: u64,
    }
    let counter = Cell::new(0);
    let step = || {
        counter.set(counter.get() + 1);
        counter.get()
    };
    let mem = Recorder::default();
    let outputs: Vec<Box<dyn Sink>> = vec![Box::new(Inspect), Box::new(mem.clone())];
    let ctx = Emitter::builder()
        .sink(FilterSink::by_name(outputs, |name| name != "disabled"))
        .build()
        .scope();
    let stats = Stats { rows: 42 };
    let name = String::from("orders");
    {
        let _scope = ctx.enter();
        monotelemetry::event!("disabled", detail = serde_json::json!({"id": step()}));
        monotelemetry::event!(
            "checkout.finished",
            http = serde_json::json!({"status": 200 + step(), "method": "GET"}),
            extra = serde_json::json!({"type": "table", "id": step(), "stats": stats}),
            items = (
                serde_json::json!({"id": step(), "label": name}),
                false,
                None::<u8>
            ),
            stats,
            message = format_args!("read {name}"),
            "literal.key" = format_args!("{name:?}"),
            route = "/users/{id}",
        );
    }
    assert_eq!(counter.get(), 3);
    let events = mem.take();
    let body = &events[0].body;
    assert_eq!(
        serde_json::json!(body.get("http").unwrap()),
        serde_json::json!({"method": "GET", "status": 201})
    );
    assert_eq!(body.get("items").unwrap()[0]["label"], name);
    assert_eq!(body.get("extra").unwrap()["type"], "table");
    assert_eq!(body.get("extra").unwrap()["id"], 2);
    assert_eq!(body.get("extra").unwrap()["stats"]["rows"], 42);
    assert_eq!(body.get("message").unwrap(), "read orders");
    assert_eq!(body.get("literal.key").unwrap(), "\"orders\"");
    assert_eq!(body.get("route").unwrap(), "/users/{id}");
}

#[tokio::test]
async fn nested_fields_keep_rust_expressions_and_send_futures() {
    let mem = Recorder::default();
    let ctx = Emitter::builder().sink(mem.clone()).build().scope();
    tokio::spawn(
        async {
            #[derive(Serialize)]
            struct Data {
                ready: bool,
                value: u32,
            }
            let name = String::from("outer");
            let a = 4;
            monotelemetry::event!(
                "expr",
                name = &name,
                data = Data {ready: a < 5, value: async { tokio::task::yield_now().await; 3u32 }.await},
                path = serde_json::json!({"id": ::std::convert::identity(a), "label": String::from("ok")}),
                b = <std::collections::BTreeMap<u32, u8>>::from([(1, 42)])[&1],
                id = std::convert::identity::<Result<i32,u8>>(Ok(9)).unwrap(),
                block = {let delta = 2; a + delta},
                many = [7; 3],
                empty = [0_u8; 0],
            );
            assert_eq!(name, "outer");
        }
        .in_scope(ctx),
    )
    .await
    .unwrap();
    let events = mem.take();
    assert_eq!(
        serde_json::json!(events[0].body.get("data").unwrap()),
        serde_json::json!({"ready":true,"value":3})
    );
    assert_eq!(events[0].body.get("b").unwrap(), 42);
    assert_eq!(
        serde_json::json!(events[0].body.get("path").unwrap()),
        serde_json::json!({"id":4,"label":"ok"})
    );
    assert_eq!(events[0].body.get("id").unwrap(), 9);
    assert_eq!(events[0].body.get("block").unwrap(), 6);
    assert_eq!(
        serde_json::json!(events[0].body.get("many").unwrap()),
        serde_json::json!([7, 7, 7])
    );
    assert_eq!(
        serde_json::json!(events[0].body.get("empty").unwrap()),
        serde_json::json!([])
    );
}

#[test]
fn nested_and_duplicate_fields_have_one_json_representation() {
    let output = Output::default();
    let memory = Recorder::default();
    let app = Emitter::builder()
        .sink(JsonSink::new(output.clone()))
        .sink(memory.clone())
        .build();
    monotelemetry::event!(
        app,
        "test\n\"event",
        a = true,
        detail = serde_json::json!({"x": null,"y":"last"}),
        a = false
    );
    let bytes = output.0.lock().unwrap();
    let record = memory.take().pop().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap(),
        serde_json::to_value(&record).unwrap()
    );
    assert_eq!(
        serde_json::json!(record.body.get("detail").unwrap()),
        serde_json::json!({"x":null,"y":"last"})
    );
    assert_eq!(record.body.get("a").unwrap(), false);
    let line = std::str::from_utf8(&bytes).unwrap();
    assert_eq!(line.matches("\"a\":").count(), 1);
    assert_eq!(line.matches("\"x\":").count(), 1);
}

#[test]
fn collected_fields_keep_the_last_value_in_source_order() {
    let mut body = Body::from([("id", 1.into()), ("id", 2.into()), ("ok", true.into())]);
    assert_eq!(
        serde_json::to_string(&body).unwrap(),
        r#"{"id":2,"ok":true}"#
    );
    assert_eq!(body.remove("id"), Some(2.into()));
    assert!(!body.contains_key("id"));

    let names: Vec<_> = (0..64).map(|i| format!("k{i}")).collect();
    let mut fields = Vec::new();
    for (index, key) in names.iter().enumerate() {
        fields.push((key.clone(), index.into()));
        fields.push((String::from("repeat"), index.into()));
    }
    let body: Body = fields.into_iter().collect();
    let keys: Vec<_> = body.iter().map(|(k, _)| k).collect();
    assert_eq!(keys.len(), names.len() + 1);
    assert_eq!(&keys[..names.len()], names);
    assert_eq!(keys.last(), Some(&"repeat"));
    assert_eq!(serde_json::to_value(body).unwrap()["repeat"], 63);
}

#[test]
fn owned_and_serialized_fields_preserve_large_nested_values() {
    let memory = Recorder::default();
    let app = Emitter::builder().sink(memory.clone()).build();
    let mut payload = serde_json::json!({"rows": vec![7; 5000]});
    for _ in 0..70 {
        payload = Value::Array(vec![payload]);
    }
    monotelemetry::event!(
        app,
        "query.plan",
        borrowed = &payload,
        owned = payload.clone()
    );
    let event = memory.take().pop().unwrap();
    assert_eq!(
        serde_json::json!(event.body.get("borrowed").unwrap()),
        payload
    );
    assert_eq!(serde_json::json!(event.body.get("owned").unwrap()), payload);
}

#[test]
fn json_envelope_uses_canonical_field_order() {
    let raw = Output::default();
    let memory = Recorder::default();
    let app = Emitter::builder()
        .source("service", "checkout")
        .sink(JsonSink::new(raw.clone()))
        .sink(memory.clone())
        .build();
    {
        let _emitter = app.bind();
        let _scope = Context::current().with("order_id", "ord_42").bind();
        monotelemetry::event!("order.created", items = 3);
    }

    let line = String::from_utf8(raw.0.lock().unwrap().clone()).unwrap();
    let owned = serde_json::to_string(&memory.take()[0]).unwrap();
    for encoded in [&line, &owned] {
        let positions: Vec<_> = [
            "\"time\":",
            "\"name\":",
            "\"body\":",
            "\"source\":",
            "\"context\":",
        ]
        .into_iter()
        .map(|needle| encoded.find(needle).expect(needle))
        .collect();
        assert!(positions.windows(2).all(|w| w[0] < w[1]), "{encoded}");
    }
}

#[test]
fn event_sampling_runs_once_per_delivery_through_wrapped_sinks() {
    struct Wrapped<S>(S);

    impl<S: Sink> Sink for Wrapped<S> {
        fn enabled(&self, name: &str) -> bool {
            self.0.enabled(name)
        }

        fn emit(&self, event: Event) {
            self.0.emit(event);
        }
    }

    let memory = Recorder::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let alternating = FilterSink::by_event(memory.clone(), move |_| {
        counter.fetch_add(1, Ordering::Relaxed).is_multiple_of(2)
    });
    let outputs: Vec<Box<dyn Sink>> = vec![
        Box::new(FilterSink::by_name(memory.clone(), |_| false)),
        Box::new(Arc::new(Wrapped(alternating))),
    ];
    let app = Emitter::builder()
        .sink(FilterSink::by_name(outputs, |name| name == "file.saved"))
        .build();
    let evaluated = Cell::new(0);
    monotelemetry::event!(
        app,
        "file.opened",
        index = {
            evaluated.set(evaluated.get() + 1);
            -1
        }
    );
    for i in 0..6 {
        monotelemetry::event!(
            app,
            "file.saved",
            index = {
                evaluated.set(evaluated.get() + 1);
                i
            }
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 6);
    assert_eq!(evaluated.get(), 6);
    let events = memory.take();
    assert_eq!(
        events
            .iter()
            .map(|e| e.body.get("index").unwrap())
            .collect::<Vec<_>>(),
        [&0, &2, &4]
    );
}

#[test]
fn a_map_can_rewrite_all_fields_without_affecting_siblings() {
    let changed = Recorder::default();
    let untouched = Recorder::default();
    let rejected = Recorder::default();
    let outputs: Vec<Box<dyn Sink>> = vec![
        Box::new(FilterSink::by_name(rejected.clone(), |name| {
            name == "internal"
        })),
        Box::new(FilterSink::by_event(
            FilterSink::by_name(changed.clone(), |name| name == "public"),
            |event| event.context.get("redacted") == Some("yes"),
        )),
    ];
    let mapped = MapSink::new(outputs, |mut event| {
        event.time = 0;
        event.name = "public".into();
        event.body.remove("secret");
        event.source.insert("service", "external".into());
        event.context.remove("user_id");
        event.context.insert("redacted", "yes");
        event
    });
    let app = Emitter::builder()
        .source("service", "internal")
        .sink(mapped)
        .sink(untouched.clone())
        .build();
    let _emitter = app.bind();
    let _guard = Context::current().with("user_id", "U7").bind();
    monotelemetry::event!(
        app,
        "internal",
        secret = true,
        data = serde_json::json!({"list": [1,2]})
    );
    assert!(rejected.take().is_empty());
    let original = untouched.take().pop().unwrap();
    assert_eq!(original.name, "internal");
    assert_eq!(original.body.get("secret").unwrap(), true);
    assert_eq!(original.source.get("service").unwrap(), "internal");
    assert_eq!(original.context.get("user_id"), Some("U7"));
    assert_eq!(original.context.get("redacted"), None);
    let event = changed.take().pop().unwrap();
    assert_eq!(event.time, 0);
    assert_eq!(event.name, "public");
    assert!(!event.body.contains_key("secret"));
    assert_eq!(
        event.body.get("data").unwrap(),
        original.body.get("data").unwrap()
    );
    assert_eq!(event.source.get("service").unwrap(), "external");
    assert_eq!(event.context.get("user_id"), None);
    assert_eq!(event.context.get("redacted"), Some("yes"));
    assert_eq!(Context::current().get("user_id"), Some("U7"));
}

#[test]
fn field_names_and_callsite_survive_mapping_and_fanout() {
    let first = Recorder::default();
    let last = Recorder::default();
    let outputs: Vec<Box<dyn Sink>> = vec![Box::new(first.clone()), Box::new(last.clone())];
    let app = Emitter::builder()
        .sink(MapSink::new(outputs, |event| event))
        .build();
    let line = line!() + 1;
    monotelemetry::event!(app, "joined", user_id = 1, "post.id" = 2);
    for recorder in [first, last] {
        let event = recorder.take().pop().unwrap();
        assert_eq!(
            event.source.get("code_location").unwrap(),
            format!("{}:{line}", file!()).as_str()
        );
        assert_eq!(event.body.get("user_id").unwrap(), 1);
        assert_eq!(event.body.get("post.id").unwrap(), 2);
    }
}

#[test]
#[cfg_attr(miri, ignore)]
fn terminal_keeps_domain_fields_and_escapes_line_breaks() {
    if std::env::var_os("MTEL_TERMINAL_CHILD").is_none() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "terminal_keeps_domain_fields_and_escapes_line_breaks",
            ])
            .env("MTEL_TERMINAL_CHILD", "1")
            .output()
            .unwrap();
        assert!(child.status.success());
        let output = String::from_utf8(child.stderr).unwrap();
        let lines: Vec<_> = output.lines().collect();
        assert_eq!(lines.len(), 2);
        for line in &lines {
            let (time, fields) = line.split_once(' ').unwrap();
            assert!(time.parse::<Timestamp>().is_ok());
            assert_eq!(time.len(), 24);
            assert!(time.ends_with('Z'));
            assert!(fields.starts_with(r#"comment.posted post_id="local" note="a\nb" "#));
            assert!(fields.ends_with(r#" post_id="P42""#));
        }
        assert!(!lines[0].contains("component="));
        assert!(!lines[0].contains("code_location="));
        assert!(!lines[0].contains("service="));
        assert!(lines[1].contains(r#" component="api""#));
        assert!(lines[1].contains(" code_location="));
        assert!(lines[1].contains(r#" service="comments""#));
        return;
    }
    let sink = TerminalSink::new().color(false);
    let app = Emitter::builder()
        .source("service", "comments")
        .source("component", "api")
        .sink(sink.clone())
        .sink(sink.show_source(true))
        .build();
    let _emitter = app.bind();
    let _guard = Context::current().with("post_id", "P42").bind();
    monotelemetry::event!("comment.posted", post_id = "local", note = "a\nb");
}

#[test]
fn event_json_round_trips_signed_unix_nanoseconds() {
    let capture = Recorder::default();
    let app = Emitter::builder().sink(capture.clone()).build();
    monotelemetry::event!(app, "sample");
    let mut event = capture.take().pop().unwrap();
    let days = (-106_751_i64..=106_751)
        .step_by(37)
        .map(|day| day * 86_400_000_000_000);
    for time in days.chain([i64::MIN, -1, 0, 1, 123_456_000, i64::MAX]) {
        event.time = time;
        let json = serde_json::to_value(&event).unwrap();
        assert_eq!(
            json["time"],
            Timestamp::from_nanosecond(i128::from(time))
                .unwrap()
                .to_string()
        );
    }
}

#[derive(Clone)]
struct Buffered(Drain);

impl Sink for Buffered {
    fn emit(&self, _: Event) {}

    fn drains(&self) -> Vec<Drain> {
        vec![self.0.clone()]
    }
}

#[tokio::test]
async fn only_active_emitters_count_toward_shared_writer_shutdown() {
    let log = Arc::new(Mutex::new(vec![]));
    let observer = Arc::downgrade(&log);
    let output = Buffered(Drain::new(
        log.clone(),
        |log| async move {
            log.lock().unwrap().push(false);
        },
        |log| async move {
            log.lock().unwrap().push(true);
        },
    ));
    let first = Emitter::builder()
        .sink(output.clone())
        .sink(FilterSink::by_name(output.clone(), |_| false))
        .build();
    let last = Emitter::builder().sink(output.clone()).build();
    let temporary = Emitter::builder().sink(output.clone()).build();
    drop(temporary);
    first.flush().await;
    first.shutdown().await;
    last.shutdown().await;
    first.shutdown().await;
    last.flush().await;
    assert_eq!(
        *observer.upgrade().unwrap().lock().unwrap(),
        [false, false, true]
    );
}

#[test]
fn concurrent_emitters_close_the_writer_once() {
    use std::sync::Barrier;

    let closes = Arc::new(AtomicUsize::new(0));
    let output = Buffered(Drain::new(
        closes.clone(),
        |_| async {},
        |closes| async move {
            closes.fetch_add(1, Ordering::Relaxed);
        },
    ));
    let barrier = Barrier::new(16);
    let emitters: Vec<_> = (0..16)
        .map(|_| Emitter::builder().sink(output.clone()).build())
        .collect();
    std::thread::scope(|threads| {
        for emitter in &emitters {
            threads.spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap();
                barrier.wait();
                runtime.block_on(emitter.shutdown());
            });
        }
    });
    assert_eq!(closes.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn clones_resume_cancelled_shutdown_and_share_completion() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let output = Buffered(Drain::new(
        attempts.clone(),
        |_| async {},
        |attempts| async move {
            attempts.fetch_add(1, Ordering::Relaxed);
            tokio::task::yield_now().await;
        },
    ));
    let app = Emitter::builder().sink(output).build();
    {
        let mut op = std::pin::pin!(app.shutdown());
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(op.as_mut().poll(&mut cx).is_pending());
    }
    let copy = app.clone();
    tokio::join!(app.shutdown(), copy.shutdown());
    app.shutdown().await;
    assert_eq!(attempts.load(Ordering::Relaxed), 1);
}
