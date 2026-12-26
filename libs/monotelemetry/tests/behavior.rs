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

use monotelemetry::Context;
use monotelemetry::Drain;
use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::FilterSink;
use monotelemetry::JsonSink;
use monotelemetry::MemorySink;
use monotelemetry::MultiSink;
use monotelemetry::NameFilterSink;
use monotelemetry::OwnedEvent;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::Sink;
use serde::Serialize;
use serde::ser::SerializeSeq as _;
use serde_json::Value;
use tokio::sync::oneshot;

#[derive(Default)]
struct Capture(Mutex<Vec<Value>>);

impl Sink for Capture {
    fn emit(&self, event: &Event<'_>) {
        let value = serde_json::to_value(event).unwrap();
        self.0.lock().unwrap().push(value);
    }
}

#[test]
fn typed_domain_fields_round_trip_without_a_severity() {
    let memory = MemorySink::new();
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
        monotelemetry::event!("plan.changed", tier = { old: 2, new: 3 });
        monotelemetry::event!("order.paid");
    }
    let events = memory.take();
    assert_eq!(events.len(), 5);
    assert_eq!(events[0].body["stage"], 42);
    assert_eq!(events[1].body["attempt"], 2);
    assert_eq!(events[2].body["tier"], "enterprise");
    assert_eq!(
        events[3].body["tier"],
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
        assert_eq!(line["time"], serde_json::to_value(event.time).unwrap());
        assert!(line.get("level").is_none());
        assert_eq!(serde_json::to_value(event).unwrap(), line);
        assert_eq!(serde_json::from_value::<OwnedEvent>(line).unwrap(), *event);
    }
}

#[test]
fn emitter_binding_tracks_live_context_while_a_snapshot_keeps_its_own() {
    let events = MemorySink::new();
    let app = Emitter::builder()
        .source("service", "app")
        .sink(events.clone())
        .build();
    let audit = Emitter::builder()
        .source("service", "audit")
        .sink(events.clone())
        .build();

    let base = app.bind();
    let request = Context::new().with("user_id", "U7").bind();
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
    assert!(Scope::current_if_enabled().is_none());
    assert!(Context::current().is_empty());

    let events = events.take();
    assert_eq!(events.len(), 4);
    for (event, (service, user)) in events.iter().zip([
        ("audit", Some("U7")),
        ("audit", None),
        ("app", Some("U7")),
        ("audit", None),
    ]) {
        assert_eq!(event.source["service"], service);
        assert_eq!(event.context.get("user_id"), user);
    }
}

#[test]
fn filtering_and_fanout() {
    let finished = Arc::new(Capture::default());
    let storage = Arc::new(Capture::default());
    let all = Arc::new(Capture::default());
    let emitter = Emitter::builder()
        .sink(NameFilterSink::new(finished.clone(), |name| {
            name == "query.finished"
        }))
        .sink(NameFilterSink::new(storage.clone(), |name| {
            name.starts_with("storage.")
        }))
        .sink(NameFilterSink::new(all.clone(), |name| {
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
            outcome,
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
    let inspected = MemorySink::new();
    let kept = MemorySink::new();
    let seen = inspected.clone();
    let scope = Emitter::builder()
        .source("service", "db")
        .sink(FilterSink::new(
            NameFilterSink::new(kept.clone(), |name| name == "query"),
            move |event| {
                seen.emit(event);
                event.source.get("service").and_then(|v| v.as_str()) == Some("db")
                    && event.context.get("tenant") == Some("acme")
                    && matches!(
                        event.body.get("status"),
                        Some(monotelemetry::Value::Str("slow"))
                    )
            },
        ))
        .build()
        .scope();
    let mut evaluated = false;
    {
        let _scope = scope.with("tenant", "acme").enter();
        assert!(scope.prepare("query").is_some());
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
    let left = MemorySink::new();
    let right = MemorySink::new();
    let included = |name: &str| name == "included";
    let acme_request = |event: &Event<'_>| event.context.get("tenant") == Some("acme");
    let a = NameFilterSink::new(FilterSink::new(left.clone(), acme_request), included);
    let b = FilterSink::new(NameFilterSink::new(right.clone(), included), acme_request);
    let baggage = Context::new();
    let acme = baggage.clone().with("tenant", "acme");
    for (name, context) in [
        ("ignored", &acme),
        ("included", &baggage),
        ("included", &acme),
    ] {
        let event = Event {
            time: monotelemetry::Timestamp::now(),
            name,
            source: Default::default(),
            context,
            body: monotelemetry::Fields::default(),
        };
        a.emit(&event);
        b.emit(&event);
    }
    let events = left.take();
    assert_eq!(events, right.take());
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "included");
    assert_eq!(events[0].context, acme);
}

#[test]
fn sink_combinators_preserve_early_filtering_and_independent_routes() {
    let left = MemorySink::new();
    let right = MemorySink::new();
    let never = MemorySink::new();
    let left_route: Arc<dyn Sink> =
        Arc::new(NameFilterSink::new(left.clone(), |name| name == "left"));
    let right_route: Box<dyn Sink> =
        Box::new(NameFilterSink::new(right.clone(), |name| name == "right"));
    let ctx = Emitter::builder()
        .sink(MultiSink::new(vec![Box::new(left_route), right_route]))
        .sink(FilterSink::new(
            NameFilterSink::new(never.clone(), |_| false),
            |_| panic!("disabled sink was called"),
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
    assert_eq!(right[0].body["value"], 2);
    assert!(never.take().is_empty());
}

#[test]
fn grouped_sinks_receive_all_matching_events() {
    let left = MemorySink::new();
    let right = MemorySink::new();
    let ctx = Emitter::builder()
        .sink(FilterSink::new(
            NameFilterSink::new(
                MultiSink::new(vec![Box::new(left.clone()), Box::new(right.clone())]),
                |name| name == "read",
            ),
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
    assert_eq!(events[0].body["id"], 1);
    assert_eq!(events[1].body["id"], 3);
}

#[test]
fn suppression_keeps_context_and_restores_emission_after_nested_calls() {
    let memory = MemorySink::new();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let request = emitter.scope().with("tenant", "acme");
    {
        let _scope = request.enter();
        Scope::suppress(|| {
            assert_eq!(Scope::current().get("tenant"), Some("acme"));
            Scope::suppress(|| monotelemetry::event!("nested"));
            monotelemetry::event!(emitter, "explicit");
            request.emit("direct", monotelemetry::Fields::default());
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
    let memory = MemorySink::new();
    let emitter = Emitter::builder()
        .sink(NameFilterSink::new(memory.clone(), |name| {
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
        ctx.emit("ignored", monotelemetry::Fields::default());
        ctx.emit("db.read", monotelemetry::Fields::default());
    }
    let events = memory.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "db.read");
}

#[test]
fn source_json_and_context_are_independent() {
    let memory = MemorySink::new();
    let key = String::from("region");
    let emitter = Emitter::builder()
        .source("service", "api")
        .source(key.as_str(), "us")
        .source(
            "runtime",
            serde_json::json!({"pid":42, "options":[true,null,"v1"]}),
        )
        .sink(memory.clone())
        .build();
    let request = emitter.scope().with("request_id", "abc");
    let local = request.with(key.as_str(), "eu");
    drop(key);
    let _scope = local.enter();
    let line = line!() + 1;
    monotelemetry::event!("query.started");
    let event = memory.take().pop().unwrap();
    let source = serde_json::json!({
        "region":"us",
        "service":"api",
        "component":module_path!(),
        "location":format!("{}:{line}", file!()),
        "runtime":{"pid":42, "options":[true,null,"v1"]}
    });
    let context = Context::new()
        .with("request_id", "abc")
        .with("region", "eu");
    assert_eq!(Value::Object(event.source), source);
    assert_eq!(event.context, context);
    assert_eq!(request.get("region"), None);
    assert_eq!(
        event.context.iter().collect::<Vec<_>>(),
        [("request_id", "abc"), ("region", "eu")]
    );
}

#[test]
fn configured_source_fields_take_precedence_over_the_callsite() {
    let memory = MemorySink::new();
    let scope = Emitter::builder()
        .source("service", "api")
        .source("location", "fallback.rs:1")
        .source("region", "us")
        .source("component", "fallback")
        .sink(memory.clone())
        .build()
        .scope();
    {
        let _scope = scope.enter();
        monotelemetry::event!(
            "query",
            source = "user",
            component = "cart",
            location = "east"
        );
        monotelemetry::event!("query");
        scope.emit("query", monotelemetry::Fields::default());
    }
    let events = memory.take();
    let first = &events[0].source;
    assert_eq!(first["component"], "fallback");
    assert_eq!(events[0].body["source"], "user");
    assert_eq!(events[0].body["component"], "cart");
    assert_eq!(events[0].body["location"], "east");
    assert_eq!(first, &events[1].source);
    assert_eq!(first, &events[2].source);
    assert_eq!(events[2].source["location"], "fallback.rs:1");
    assert_eq!(events[2].source["component"], "fallback");
    assert_eq!(first.len(), 4);
    assert_eq!(first["region"], "us");
    assert_eq!(first["service"], "api");
}

#[test]
fn source_fields_are_independent_of_baggage_limits() {
    let memory = MemorySink::new();
    let mut builder = Emitter::builder().source("location", "fallback");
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
    assert_eq!(source.len(), baggage::MAX_MEMBERS + 2);
    assert_eq!(source["component"], module_path!());
    assert_eq!(source["k1"], 1);
    assert_eq!(source["location"], "fallback");
}

#[tokio::test]
async fn changing_the_emitter_preserves_the_current_request_and_restores_the_route() {
    let api = MemorySink::new();
    let db = MemorySink::new();
    let request = Emitter::builder()
        .source("service", "api")
        .sink(api.clone())
        .build()
        .scope()
        .with("request", "r42");
    let storage = Emitter::builder()
        .source("service", "db")
        .sink(db.clone())
        .build();
    async {
        let worker = storage.scope();
        assert_eq!(worker.context(), request.context());
        async {
            tokio::task::yield_now().await;
            monotelemetry::event!("db.read");
        }
        .in_scope(worker.with("shard", "3"))
        .await;
        monotelemetry::event!("api.done");
    }
    .in_scope(request.clone())
    .await;
    let query = db.take().pop().unwrap();
    assert_eq!(query.source["service"], "db");
    assert_eq!(query.context.get("request"), Some("r42"));
    assert_eq!(query.context.get("shard"), Some("3"));
    let response = api.take().pop().unwrap();
    assert_eq!(response.source["service"], "api");
    assert_eq!(&response.context, request.context());
    assert!(storage.scope().context().is_empty());
}

#[test]
fn explicit_emitter_routes_one_event_and_preserves_the_current_context() {
    let audit_log = MemorySink::new();
    let audit = Emitter::builder()
        .source("service", "audit")
        .sink(NameFilterSink::new(audit_log.clone(), |name| {
            name != "ignored"
        }))
        .build();
    monotelemetry::event!(audit, "startup");

    let local = MemorySink::new();
    let request = Emitter::builder()
        .sink(local.clone())
        .build()
        .scope()
        .with("file_id", "F42");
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
    assert_eq!(&upload.context, request.context());
    assert_eq!(upload.source["service"], "audit");
    assert_eq!(upload.source["component"], module_path!());
    assert_eq!(upload.source["location"], format!("{}:{line}", file!()));
    assert_eq!(upload.body["size_bytes"], 4096);
    assert_eq!(upload.body["emitter"], "client");
    let events = local.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "file.indexed");
}

#[test]
fn emitter_scope_captures_context_even_without_a_parent_sink() {
    let events = MemorySink::new();
    let worker = Emitter::builder().sink(events.clone()).build();
    let parent = Scope::default().with("user_id", "U7").with("task_id", "T1");
    let child = {
        let _scope = parent.enter();
        worker.scope().with("task_id", "T2")
    };
    assert_eq!(parent.get("task_id"), Some("T1"));
    assert!(Scope::current().context().is_empty());
    {
        let _scope = child.enter();
        monotelemetry::event!("task.started");
    }
    let event = events.take().pop().unwrap();
    assert_eq!(event.context.get("user_id"), Some("U7"));
    assert_eq!(event.context.get("task_id"), Some("T2"));
}

#[test]
fn replacing_context_keeps_the_emitter_and_restores_request_fields() {
    let events = MemorySink::new();
    let worker = Emitter::builder().sink(events.clone()).build();
    {
        let _scope = worker.scope().with("request_id", "R1").enter();
        {
            let _scope = worker.scope().with_context(Context::new()).enter();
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
        .source("instance_id", "worker-3")
        .sink(sink.clone())
        .build();
    let query = emitter.scope().with("query_id", "q42");
    async {
        let mut tasks = Vec::new();
        for id in 0..16 {
            let context = Scope::current().with("fragment_id", id);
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
    assert!(Scope::current().get("query_id").is_none());
    let events = sink.0.lock().unwrap();
    assert_eq!(events.len(), 17);
    for event in &events[..16] {
        assert_eq!(event["source"]["instance_id"], "worker-3");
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
    let outer = emitter.scope().with("query_id", "outer");
    let inner = emitter.scope().with("query_id", "inner");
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
    struct Recursive;

    impl Sink for Recursive {
        fn emit(&self, _: &Event<'_>) {
            monotelemetry::event!("recursive", n = unreachable_value());
        }
    }

    fn unreachable_value() -> u8 {
        panic!("recursive argument was evaluated");
    }

    let memory = MemorySink::new();
    let outer = Emitter::builder()
        .sink(Recursive)
        .sink(memory.clone())
        .build()
        .scope()
        .with("id", "outer");
    {
        let _scope = outer.enter();
        let inner = Scope::current().with("id", "inner");
        {
            let _scope = inner.enter();
            monotelemetry::event!("inner");
        }
        monotelemetry::event!("outer");
    }
    let events = memory.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].context.get("id"), Some("inner"));
    assert_eq!(events[1].context.get("id"), Some("outer"));
    assert!(memory.take().is_empty());
}

#[derive(Default, Clone)]
struct Output(Arc<Mutex<Vec<u8>>>);

impl io::Write for Output {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn json_and_memory_share_one_typed_record() {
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

    let memory = MemorySink::new();
    let output = Output::default();
    let emitter = Emitter::builder()
        .source("service", "local")
        .sink(JsonSink::new(output.clone()))
        .sink(memory.clone())
        .build();
    {
        let _scope = emitter.scope().with("service", "peer").enter();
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
            name,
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
    let records: Vec<_> = serde_json::Deserializer::from_slice(&bytes)
        .into_iter::<OwnedEvent>()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(records, memory.take());
    let record = &records[0];
    assert_eq!(record.source["service"], "local");
    assert_eq!(record.source["component"], module_path!());
    assert_eq!(record.context.get("service"), Some("peer"));
    assert_eq!(record.body["service"], "body");
    assert_eq!(record.body["stats"]["rows"], u64::MAX);
    assert_eq!(record.body["stats"]["buckets"][2], 5);
    assert_eq!(
        record.body["numbers"],
        serde_json::json!([7, -2, 0.125, u64::MAX])
    );
    assert_eq!(record.body["type"], "read");
    assert_eq!(record.body["label"], "abc\n");
    assert_eq!(records[1].name, "query.diagnostic");
    assert_eq!(records[1].context, record.context);
    assert_eq!(records[1].body["stats"], Value::Null);
    assert_eq!(records[1].body["outcome"], "failed");
}

#[test]
fn borrowed_fields_preserve_types_and_source_order() {
    use monotelemetry::Value as Field;
    use monotelemetry::debug;
    use monotelemetry::display;

    struct Inspect;

    impl Sink for Inspect {
        fn emit(&self, event: &Event<'_>) {
            let http = event.body.get("http").unwrap();
            assert_eq!(http.get("status").unwrap().as_u64(), Some(201));
            assert_eq!(http.get("method").unwrap().as_str(), Some("GET"));
            assert!(matches!(event.body.get("message"), Some(Field::Fmt(_))));
            assert!(matches!(event.body.get("stats"), Some(Field::Serde(_))));
            let items = event.body.get("items").unwrap().as_array().unwrap();
            assert_eq!(items[0].get("id").unwrap().as_u64(), Some(3));
            assert_eq!(items[1].as_bool(), Some(false));
            assert!(items[2].is_null());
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
    let mem = MemorySink::new();
    let ctx = Emitter::builder()
        .sink(NameFilterSink::new(
            MultiSink::new(vec![Box::new(Inspect), Box::new(mem.clone())]),
            |name| name != "disabled",
        ))
        .build()
        .scope();
    let stats = Stats { rows: 42 };
    let name = String::from("orders");
    {
        let _scope = ctx.enter();
        monotelemetry::event!("disabled", detail = { id: step() });
        monotelemetry::event!(
            "checkout.finished",
            http = { status: 200 + step(), method: "GET" },
            extra = { r#type: "table", id: step(), stats },
            items = [{id: step(), label: display(&name)}, false, None::<u8>],
            stats,
            message = format_args!("read {name}"),
            "literal.key" = debug(&name),
            route = "/users/{id}",
        );
    }
    assert_eq!(counter.get(), 3);
    let events = mem.take();
    let body = &events[0].body;
    assert_eq!(
        body["http"],
        serde_json::json!({"method": "GET", "status": 201})
    );
    assert_eq!(body["items"][0]["label"], name);
    assert_eq!(body["extra"]["type"], "table");
    assert_eq!(body["extra"]["id"], 2);
    assert_eq!(body["extra"]["stats"]["rows"], 42);
    assert_eq!(body["message"], "read orders");
    assert_eq!(body["literal.key"], "\"orders\"");
    assert_eq!(body["route"], "/users/{id}");
}

#[tokio::test]
async fn nested_fields_keep_rust_expressions_and_send_futures() {
    let mem = MemorySink::new();
    let ctx = Emitter::builder().sink(mem.clone()).build().scope();
    tokio::spawn(
        async {
            let name = String::from("outer");
            let a = 4;
            monotelemetry::event!(
                "expr",
                name,
                data = {ready: a < 5, value: async { tokio::task::yield_now().await; 3u32 }.await},
                path = { id: ::std::convert::identity(a), label: { String::from("ok") } },
                b = <std::collections::BTreeMap<u32, u8>>::from([(1, 42)])[&1],
                id = std::convert::identity::<Result<i32,u8>>(Ok(9)).unwrap(),
                block = {let delta = 2; a + delta},
                many = [7; 3],
                empty = [],
            );
            assert_eq!(name, "outer");
        }
        .in_scope(ctx),
    )
    .await
    .unwrap();
    let events = mem.take();
    assert_eq!(
        events[0].body["data"],
        serde_json::json!({"ready":true,"value":3})
    );
    assert_eq!(events[0].body["b"], 42);
    assert_eq!(
        events[0].body["path"],
        serde_json::json!({"id":4,"label":"ok"})
    );
    assert_eq!(events[0].body["id"], 9);
    assert_eq!(events[0].body["block"], 6);
    assert_eq!(events[0].body["many"], serde_json::json!([7, 7, 7]));
    assert_eq!(events[0].body["empty"], serde_json::json!([]));
}

#[test]
fn bad_fields_do_not_restart_the_record_or_damage_adjacent_values() {
    struct Count<'a>(&'a Cell<usize>);

    impl Serialize for Count<'_> {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            self.0.set(self.0.get() + 1);
            s.serialize_u64(7)
        }
    }

    struct Broken;
    impl std::fmt::Display for Broken {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("unfinished")?;
            Err(std::fmt::Error)
        }
    }

    let output = Output::default();
    let n = Cell::new(0);
    {
        let _emitter = Emitter::builder()
            .sink(JsonSink::new(output.clone()))
            .build()
            .bind();
        monotelemetry::event!("bad.field", before = Count(&n), bad = monotelemetry::display(&Broken),
            complex = { empty: {}, array: [1, [], { quote: "\"\\\n" }] },
            too_wide = vec![false; 5000], after = u128::MAX);
    }
    assert_eq!(n.get(), 1);
    let event: OwnedEvent = serde_json::from_slice(&output.0.lock().unwrap()).unwrap();
    assert_eq!(event.body["before"], 7);
    assert!(event.body["bad"].is_null());
    assert!(event.body["too_wide"].is_null());
    assert_eq!(
        event.body["complex"],
        serde_json::json!({"empty":{}, "array":[1,[],{"quote":"\"\\\n"}]})
    );
    assert_eq!(event.body["after"], u128::MAX.to_string());
}

#[test]
fn nested_and_duplicate_fields_have_one_json_representation() {
    use monotelemetry::Fields;
    use monotelemetry::Value as Field;

    let output = Output::default();
    let memory = MemorySink::new();
    let attrs = Context::new();
    let entries = [("x", 1.into()), ("x", Field::Null), ("y", "last".into())];
    let fields = [
        ("a", true.into()),
        ("detail", Field::Object(&entries)),
        ("a", false.into()),
    ];
    let event = Event {
        time: monotelemetry::Timestamp::UNIX_EPOCH,
        name: "test\n\"event",
        source: Default::default(),
        context: &attrs,
        body: Fields(&fields),
    };
    MultiSink::new(vec![
        Box::new(JsonSink::new(output.clone())),
        Box::new(memory.clone()),
    ])
    .emit(&event);
    let bytes = output.0.lock().unwrap();
    let record: OwnedEvent = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(record, memory.take()[0]);
    assert_eq!(
        record.body["detail"],
        serde_json::json!({"x":null,"y":"last"})
    );
    assert_eq!(record.body["a"], false);
    let line = std::str::from_utf8(&bytes).unwrap();
    assert_eq!(line.matches("\"a\":").count(), 1);
    assert_eq!(line.matches("\"x\":").count(), 1);
    assert_eq!(line.trim_end(), serde_json::to_string(&event).unwrap());
}

#[test]
fn wide_objects_keep_the_last_value_in_source_order() {
    let names: Vec<_> = (0..64).map(|i| format!("k{i}")).collect();
    let mut fields = Vec::new();
    for (index, key) in names.iter().enumerate() {
        fields.push((key.as_str(), index.into()));
        fields.push(("repeat", index.into()));
    }
    let fields = monotelemetry::Fields(&fields);
    let keys: Vec<_> = fields.unique().map(|(k, _)| k).collect();
    assert_eq!(keys.len(), names.len() + 1);
    assert_eq!(&keys[..names.len()], names);
    assert_eq!(keys.last(), Some(&"repeat"));
    assert_eq!(serde_json::to_value(fields).unwrap()["repeat"], 63);
    assert_eq!(
        monotelemetry::Value::Object(fields.0).to_owned_value()["repeat"],
        63
    );
}

#[test]
fn bounded_traversal_preserves_the_rest_of_the_event() {
    struct Nested(usize);
    impl Serialize for Nested {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            if self.0 == 0 {
                return s.serialize_str("leaf");
            }
            let mut seq = s.serialize_seq(Some(1))?;
            seq.serialize_element(&Nested(self.0 - 1))?;
            seq.end()
        }
    }
    let mem = MemorySink::new();
    let out = Output::default();
    let ctx = Emitter::builder()
        .sink(JsonSink::new(out.clone()))
        .sink(mem.clone())
        .build()
        .scope();
    {
        let _scope = ctx.enter();
        monotelemetry::event!("nested", tree = { items: [Nested(1000)] }, tail = 11);
    }
    let record: OwnedEvent = serde_json::from_slice(&out.0.lock().unwrap()).unwrap();
    assert_eq!(record, mem.take()[0]);
    assert_eq!(record.body["tail"], 11);
    let mut value = &record.body["tree"]["items"][0];
    let mut count = 0;
    while let Some(first) = value.as_array().and_then(|items| items.first()) {
        count += 1;
        value = first;
    }
    assert!(count > 0 && count < 1000);
    assert!(value.is_null());
}

#[test]
fn json_writer_can_reenter_without_relocking_or_mixing_buffers() {
    struct Reentrant {
        nested: std::sync::Weak<JsonSink<Reentrant>>,
        output: Output,
    }
    impl io::Write for Reentrant {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let sink = self.nested.upgrade().unwrap();
            let ctx = Emitter::builder()
                .sink(sink)
                .sink(JsonSink::new(self.output.clone()))
                .build()
                .scope();
            {
                let _scope = ctx.enter();
                monotelemetry::event!("inside", ok = true);
            }
            self.output.write(bytes)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let output = Output::default();
    let sink = Arc::new_cyclic(|nested| {
        JsonSink::new(Reentrant {
            nested: nested.clone(),
            output: output.clone(),
        })
    });
    let attrs = Context::new();
    sink.emit(&Event {
        time: monotelemetry::Timestamp::UNIX_EPOCH,
        name: "outside",
        source: Default::default(),
        context: &attrs,
        body: Default::default(),
    });
    let bytes = output.0.lock().unwrap();
    let records: Vec<_> = serde_json::Deserializer::from_slice(&bytes)
        .into_iter::<OwnedEvent>()
        .map(Result::unwrap)
        .collect();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].name, "inside");
    assert_eq!(records[1].name, "outside");
}

#[test]
fn serde_and_native_values_share_depth_limits() {
    use monotelemetry::Value as Field;

    #[derive(Serialize)]
    struct Envelope<'a> {
        item: Field<'a>,
    }
    fn mixed(depth: u16, check: &mut dyn FnMut(Field<'_>)) {
        if depth == 0 {
            check(Field::from(42));
            return;
        }
        mixed(depth - 1, &mut |inner| {
            let env = Envelope { item: inner };
            check(Field::Array(&[Field::serde(&env)]));
        });
    }

    mixed(100, &mut |value| {
        let encoded = serde_json::to_string(&value).unwrap();
        let parsed: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(value.to_owned_value(), parsed);
        assert!(encoded.contains("null"));
    });
    let values = [Field::Bool(true); 5000];
    assert!(
        serde_json::to_value(Field::Array(&values))
            .unwrap()
            .is_null()
    );
}

#[test]
fn json_envelope_uses_canonical_field_order() {
    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buffer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let raw = Buffer::default();
    let memory = MemorySink::new();
    let app = Emitter::builder()
        .source("service", "checkout")
        .sink(JsonSink::new(raw.clone()))
        .sink(memory.clone())
        .build();
    {
        let _scope = app.scope().with("order_id", "ord_42").enter();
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
fn filters_choose_each_destination_once_before_building_fields() {
    let memory = MemorySink::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let alternating = NameFilterSink::new(memory.clone(), move |_| {
        counter.fetch_add(1, Ordering::Relaxed).is_multiple_of(2)
    });
    let outputs = MultiSink::new(vec![
        Box::new(NameFilterSink::new(memory.clone(), |_| false)),
        Box::new(Arc::new(alternating)),
    ]);
    let app = Emitter::builder()
        .sink(FilterSink::new(outputs, |_| true))
        .build();
    let evaluated = Cell::new(0);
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
    assert_eq!(evaluated.get(), 3);
    let events = memory.take();
    assert_eq!(
        events.iter().map(|e| &e.body["index"]).collect::<Vec<_>>(),
        [&0, &2, &4]
    );
}

#[tokio::test]
async fn emitter_flushes_buffered_json_writers() {
    let output = Output::default();
    let app = Emitter::builder()
        .sink(JsonSink::new(io::BufWriter::new(output.clone())))
        .build();
    monotelemetry::event!(app, "file.saved");
    app.flush().await.unwrap();
    let record: OwnedEvent = serde_json::from_slice(&output.0.lock().unwrap()).unwrap();
    assert_eq!(record.name, "file.saved");
}

#[tokio::test]
async fn custom_wrappers_drain_a_shared_writer_once_per_operation() {
    struct Wrapped<S>(S);

    impl<S: Sink> Sink for Wrapped<S> {
        fn emit(&self, event: &Event<'_>) {
            self.0.emit(event);
        }

        fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
            self.0.drain(drain);
        }
    }

    struct Writer(Arc<AtomicUsize>);

    impl io::Write for Writer {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let output = Arc::new(JsonSink::new(Writer(calls.clone())));
    let app = Emitter::builder()
        .sink(Wrapped(output.clone()))
        .sink(Wrapped(output))
        .build();
    monotelemetry::event!(app, "file.saved");
    app.flush().await.unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    monotelemetry::event!(app, "file.indexed");
    app.shutdown().await.unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn synchronous_writer_failures_surface_once_without_interrupting_other_sinks() {
    let records = monotelemetry::MemorySink::new();
    let callback = monotelemetry::FnSink::new(|event| {
        if event.name == "file.rejected" {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(())
    });
    let app = Emitter::builder()
        .sink(callback)
        .sink(records.clone())
        .build();
    monotelemetry::event!(app, "file.rejected");
    monotelemetry::event!(app, "file.saved");
    assert_eq!(
        app.flush().await.unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    app.flush().await.unwrap();
    assert_eq!(records.take().len(), 2);
    monotelemetry::event!(app, "file.rejected");
    assert_eq!(
        app.shutdown().await.unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );

    let writer = io::Cursor::new(vec![0_u8; 1].into_boxed_slice());
    let app = Emitter::builder().sink(JsonSink::new(writer)).build();
    monotelemetry::event!(app, "file.saved");
    assert_eq!(
        app.shutdown().await.unwrap_err().kind(),
        io::ErrorKind::WriteZero
    );
}

#[tokio::test]
async fn flushing_a_writer_is_suppressed_and_keeps_other_failures_visible() {
    struct Writer;
    impl io::Write for Writer {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            monotelemetry::event!("writer.flush");
            Err(io::Error::other("flush failed"))
        }
    }
    let memory = MemorySink::new();
    let app = Emitter::builder()
        .sink(memory.clone())
        .sink(JsonSink::new(Writer))
        .sink(monotelemetry::FnSink::new(|_| {
            Err(io::Error::other("callback failed"))
        }))
        .build();
    let _guard = app.bind();
    monotelemetry::event!("original");
    let message = app.flush().await.unwrap_err().to_string();
    assert!(message.contains("flush failed"));
    assert!(message.contains("callback failed"));
    assert_eq!(memory.take().len(), 1);
}
