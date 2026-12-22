use std::cell::Cell;
use std::future::pending;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;

use daymark::Baggage;
use daymark::Context;
use daymark::Emitter;
use daymark::Event;
use daymark::JsonSink;
use daymark::MemorySink;
use daymark::OwnedEvent;
use daymark::Sink;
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
fn level_is_an_ordinary_body_field() {
    let memory = MemorySink::new();
    let output = Output::default();
    let emitter = Emitter::builder()
        .sink(memory.clone())
        .sink(JsonSink::new(output.clone()))
        .build();
    let level = 42;
    emitter.context().run(|| {
        daymark::event!("player.advanced", level);
        daymark::event!("db.retry", attempt = 2, level = "warn");
        daymark::event!("account.changed", level = "enterprise");
        daymark::event!("plan.changed", level = { old: 2, new: 3 });
        daymark::event!("order.paid");
    });
    let events = memory.take();
    assert_eq!(events.len(), 5);
    assert_eq!(events[0].body["level"], 42);
    assert_eq!(events[1].body["level"], "warn");
    assert_eq!(events[2].body["level"], "enterprise");
    assert_eq!(
        events[3].body["level"],
        serde_json::json!({"old":2, "new":3})
    );
    assert!(!events[4].body.contains_key("level"));

    let bytes = output.0.lock().unwrap();
    let lines: Vec<_> = serde_json::Deserializer::from_slice(&bytes)
        .into_iter::<Value>()
        .map(Result::unwrap)
        .collect();
    assert_eq!(lines.len(), events.len());
    for (event, line) in events.iter().zip(lines) {
        assert!(line.get("level").is_none());
        assert_eq!(serde_json::to_value(event).unwrap(), line);
        assert_eq!(serde_json::from_value::<OwnedEvent>(line).unwrap(), *event);
    }
}

#[test]
fn filtering_and_fanout() {
    const FINISHED: &str = "query.finished";

    let finished = Arc::new(Capture::default());
    let storage = Arc::new(Capture::default());
    let all = Arc::new(Capture::default());
    let checks = Arc::new(Mutex::new(Vec::new()));
    let seen = checks.clone();
    let emitter = Emitter::builder()
        .sink_if(|name| name == FINISHED, finished.clone())
        .sink_if(
            move |name| {
                seen.lock().unwrap().push(name.to_owned());
                name.starts_with("storage.")
            },
            storage.clone(),
        )
        .sink_if(|name| name != "query.plan", all.clone())
        .build();

    let count = Cell::new(0);
    let evaluate = || {
        count.set(count.get() + 1);
        count.get()
    };
    daymark::event!("no.context", n = evaluate());
    emitter.context().run(|| {
        daymark::event!("query.plan", level = evaluate(), n = evaluate());
        assert_eq!(count.get(), 0);
        let outcome = String::from("failed");
        let stats = serde_json::json!({"rows": 7, "buckets": [2, 5]});
        daymark::event!(
            FINISHED,
            outcome,
            stats,
            n = evaluate(),
            route = "/query/{id}"
        );
        assert_eq!(count.get(), 1);
        daymark::event!("query.explain", message = format!("outcome={outcome}"));
        daymark::event!("storage.retry", level = "warn", n = evaluate());
        assert_eq!(count.get(), 2);
    });
    assert_eq!(
        *checks.lock().unwrap(),
        ["query.plan", FINISHED, "query.explain", "storage.retry"]
    );
    let finished = finished.0.lock().unwrap();
    let storage = storage.0.lock().unwrap();
    let all = all.0.lock().unwrap();
    assert_eq!((finished.len(), storage.len(), all.len()), (1, 1, 3));
    assert_eq!(finished[0], all[0]);
    assert_eq!(storage[0], all[2]);
    assert!(finished[0].get("level").is_none());
    assert_eq!(finished[0]["body"]["route"], "/query/{id}");
    assert_eq!(finished[0]["body"]["stats"]["buckets"][1], 5);
    assert_eq!(storage[0]["body"]["level"], "warn");
    assert_eq!(all[1]["body"]["message"], "outcome=failed");
}

#[test]
fn suppression_keeps_context_and_restores_emission_after_nested_calls() {
    let memory = MemorySink::new();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let request = emitter.context().with("tenant", "acme");
    request.run(|| {
        Context::suppress(|| {
            assert_eq!(Context::current().get("tenant"), Some("acme"));
            Context::suppress(|| daymark::event!("nested"));
            request.emit("direct", daymark::Fields::default());
            let mut evaluated = false;
            daymark::event!(
                "suppressed",
                value = {
                    evaluated = true;
                    42
                }
            );
            assert!(!evaluated);
        });
        daymark::event!("finished");
    });
    let events = memory.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "finished");
    assert_eq!(events[0].context.get("tenant"), Some("acme"));
}

#[test]
fn name_filters_suppress_recursive_events() {
    let memory = MemorySink::new();
    let emitter = Emitter::builder()
        .sink_if(
            |name| {
                Context::current().run(|| daymark::event!("recursive"));
                name.starts_with("db.")
            },
            memory.clone(),
        )
        .build();
    emitter.context().run(|| {
        let ctx = Context::current();
        ctx.emit("ignored", daymark::Fields::default());
        ctx.emit("db.read", daymark::Fields::default());
    });
    let events = memory.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "db.read");
}

#[test]
fn resource_and_context_are_independent_baggage() {
    let memory = MemorySink::new();
    let key = String::from("region");
    let emitter = Emitter::builder()
        .resource("service", "api")
        .resource(key.as_str(), "us")
        .sink(memory.clone())
        .build();
    let request = emitter.context().with("request_id", "abc");
    let local = request.with(key.as_str(), "eu");
    drop(key);
    local.run(|| daymark::event!("query.started"));
    let event = memory.take().pop().unwrap();
    let resource = Baggage::new().with("region", "us").with("service", "api");
    let context = Baggage::new()
        .with("request_id", "abc")
        .with("region", "eu");
    assert_eq!(event.resource, resource);
    assert_eq!(event.context, context);
    assert_eq!(request.get("region"), None);
    assert_eq!(
        event.context.encode_baggage().as_deref(),
        Some("region=eu,request_id=abc")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bound_tasks_share_request_fields_and_keep_local_fields_separate() {
    let sink = Arc::new(Capture::default());
    let emitter = Emitter::builder()
        .resource("instance_id", "worker-3")
        .sink(sink.clone())
        .build();
    let query = emitter.context().with("query_id", "q42");
    query
        .bind(async {
            let mut tasks = Vec::new();
            for id in 0..16 {
                let context = Context::current().with("fragment_id", id);
                tasks.push(tokio::spawn(context.bind(async move {
                    daymark::event!(
                        "fragment.finished",
                        id,
                        result = async {
                            tokio::task::yield_now().await;
                            id + 1
                        }
                        .await,
                    );
                })));
            }
            for task in tasks {
                task.await.unwrap();
            }
            tokio::spawn(async {
                daymark::event!("detached.work");
            })
            .await
            .unwrap();
            daymark::event!("query.finished");
        })
        .await;
    assert!(Context::current().get("query_id").is_none());
    let events = sink.0.lock().unwrap();
    assert_eq!(events.len(), 17);
    for event in &events[..16] {
        assert_eq!(event["resource"]["instance_id"], "worker-3");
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
            daymark::event!("scan.cancelled");
        }
    }
    let sink = Arc::new(Capture::default());
    let emitter = Emitter::builder().sink(sink.clone()).build();
    let outer = emitter.context().with("query_id", "outer");
    let inner = emitter.context().with("query_id", "inner");
    outer
        .bind(async {
            let (started, ready) = oneshot::channel();
            let task = tokio::spawn(inner.bind(async move {
                let _guard = OnDrop;
                daymark::event!("scan.started");
                started.send(()).unwrap();
                pending::<()>().await;
            }));
            ready.await.unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            daymark::event!("outer.finished");
        })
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
            daymark::event!("recursive", n = unreachable_value());
        }
    }

    fn unreachable_value() -> u8 {
        panic!("recursive argument was evaluated");
    }

    let memory = MemorySink::new();
    let outer = Emitter::builder()
        .sink((Recursive, memory.clone()))
        .build()
        .context()
        .with("id", "outer");
    outer.run(|| {
        let inner = Context::current().with("id", "inner");
        inner.run(|| daymark::event!("inner"));
        daymark::event!("outer");
    });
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
        .resource("service", "local")
        .sink(JsonSink::new(output.clone()))
        .sink(memory.clone())
        .build();
    emitter.context().with("service", "peer").run(|| {
        let stats = Stats {
            rows: u64::MAX,
            buckets: [2, 3, 5],
        };
        let name = String::from("abc");
        daymark::event!(
            "query.finished",
            stats,
            r#type = "read",
            name,
            service = "body",
            label = format!("{name}\n")
        );
        assert_eq!(name, "abc");
        daymark::event!("query.diagnostic", stats = Invalid, outcome = "failed");
    });
    let bytes = output.0.lock().unwrap();
    assert_eq!(bytes.iter().filter(|&&b| b == b'\n').count(), 2);
    let records: Vec<_> = serde_json::Deserializer::from_slice(&bytes)
        .into_iter::<OwnedEvent>()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(records, memory.take());
    let record = &records[0];
    assert_eq!(record.resource.get("service"), Some("local"));
    assert_eq!(record.context.get("service"), Some("peer"));
    assert_eq!(record.body["service"], "body");
    assert_eq!(record.body["stats"]["rows"], u64::MAX);
    assert_eq!(record.body["stats"]["buckets"][2], 5);
    assert_eq!(record.body["type"], "read");
    assert_eq!(record.body["label"], "abc\n");
    assert_eq!(records[1].name, "query.diagnostic");
    assert_eq!(records[1].context, record.context);
    assert_eq!(records[1].body["stats"], Value::Null);
    assert_eq!(records[1].body["outcome"], "failed");
}

#[test]
fn borrowed_fields_preserve_types_and_source_order() {
    use daymark::Value as Field;
    use daymark::debug;
    use daymark::display;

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
        .sink_if(|name| name != "disabled", (Inspect, mem.clone()))
        .build()
        .context();
    let stats = Stats { rows: 42 };
    let name = String::from("orders");
    ctx.run(|| {
        daymark::event!("disabled", level = "debug", detail = { id: step() });
        daymark::event!(
            "checkout.finished",
            http = { status: 200 + step(), method: "GET" },
            extra = { r#type: "table", id: step(), stats },
            items = [{id: step(), label: display(&name)}, false, None::<u8>],
            stats,
            message = format_args!("read {name}"),
            "literal.key" = debug(&name),
            route = "/users/{id}",
        );
    });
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
    let ctx = Emitter::builder().sink(mem.clone()).build().context();
    tokio::spawn(ctx.bind(async {
        let name = String::from("outer");
        let a = 4;
        daymark::event!(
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
    }))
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
    Emitter::builder()
        .sink(JsonSink::new(output.clone()))
        .build()
        .context()
        .run(|| {
            daymark::event!("bad.field", before = Count(&n), bad = daymark::display(&Broken),
            complex = { empty: {}, array: [1, [], { quote: "\"\\\n" }] },
            too_wide = vec![false; 5000], after = u128::MAX);
        });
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
    use daymark::Fields;
    use daymark::Value as Field;

    let output = Output::default();
    let memory = MemorySink::new();
    let attrs = Baggage::new();
    let entries = [("x", 1.into()), ("x", Field::Null), ("y", "last".into())];
    let fields = [
        ("a", true.into()),
        ("detail", Field::Object(&entries)),
        ("a", false.into()),
    ];
    let event = Event {
        ts: daymark::Timestamp::UNIX_EPOCH,
        name: "test\n\"event".into(),
        resource: &attrs,
        context: &attrs,
        body: Fields(&fields),
    };
    (JsonSink::new(output.clone()), memory.clone()).emit(&event);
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
    let fields = daymark::Fields(&fields);
    let keys: Vec<_> = fields.unique().map(|(k, _)| k).collect();
    assert_eq!(keys.len(), names.len() + 1);
    assert_eq!(&keys[..names.len()], names);
    assert_eq!(keys.last(), Some(&"repeat"));
    assert_eq!(serde_json::to_value(fields).unwrap()["repeat"], 63);
    assert_eq!(
        daymark::Value::Object(fields.0).to_owned_value()["repeat"],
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
        .sink((JsonSink::new(out.clone()), mem.clone()))
        .build()
        .context();
    ctx.run(|| daymark::event!("nested", tree = { items: [Nested(1000)] }, tail = 11));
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
                .context();
            ctx.run(|| daymark::event!("inside", ok = true));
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
    let attrs = Baggage::new();
    sink.emit(&Event {
        ts: daymark::Timestamp::UNIX_EPOCH,
        name: "outside".into(),
        resource: &attrs,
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
    use daymark::Value as Field;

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
