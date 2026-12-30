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

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::sink::FilterSink;
use monotelemetry_test::Recorder;
use monotelemetry_tracing::Translator;
use tracing::Subscriber;
use tracing::subscriber::with_default;
use tracing_subscriber::Layer;
use tracing_subscriber::layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry;

#[test]
fn sinks_can_exclude_specific_levels_without_losing_unleveled_events() {
    let memory = Recorder::default();
    let selected = Recorder::default();
    let emitter = Emitter::builder()
        .sink(memory.clone())
        .sink(FilterSink::by_event(selected.clone(), |event| {
            !matches!(
                event.body.get("level").and_then(|v| v.as_str()),
                Some("trace" | "debug")
            )
        }))
        .build();
    let subscriber = registry().with(Translator::new().layer());
    with_default(subscriber, || {
        let _emitter = emitter.bind();
        tracing::trace!("trace");
        tracing::debug!("debug");
        tracing::info!("info");
        tracing::warn!("warn");
        tracing::error!("error");
        tracing::warn!(name: "failed", target: "game", level = 42, message = "no moves");
        monotelemetry::event!("order.paid");
    });
    let events = memory.take();
    assert_eq!(events.len(), 7);
    for (event, level) in events
        .iter()
        .zip(["trace", "debug", "info", "warn", "error"])
    {
        assert_eq!(event.body["level"], level);
    }
    assert_eq!(events[5].name, "failed");
    assert_eq!(events[5].source.get_str("component").unwrap(), "game");
    assert_eq!(events[5].body["level"], 42);
    assert_eq!(events[5].body["message"], "no moves");
    assert_eq!(events[6].name, "order.paid");
    assert!(!events[6].body.contains_key("level"));
    assert_eq!(selected.take(), events[2..]);
}

#[test]
fn the_translator_does_not_filter_sibling_layers() {
    #[derive(Clone, Default)]
    struct Sibling {
        spans: Arc<AtomicUsize>,
        updates: Arc<AtomicUsize>,
        events: Arc<AtomicUsize>,
    }

    impl<S: Subscriber> Layer<S> for Sibling {
        fn on_new_span(
            &self,
            _: &tracing::span::Attributes<'_>,
            _: &tracing::Id,
            _: layer::Context<'_, S>,
        ) {
            self.spans.fetch_add(1, Ordering::Relaxed);
        }

        fn on_record(
            &self,
            _: &tracing::Id,
            _: &tracing::span::Record<'_>,
            _: layer::Context<'_, S>,
        ) {
            self.updates.fetch_add(1, Ordering::Relaxed);
        }

        fn on_event(&self, _: &tracing::Event<'_>, _: layer::Context<'_, S>) {
            self.events.fetch_add(1, Ordering::Relaxed);
        }
    }

    let memory = Recorder::default();
    let emitter = Emitter::builder()
        .sink(FilterSink::by_event(
            FilterSink::by_name(memory.clone(), |name| name == "log"),
            |event| {
                event.source.get_str("component") == Some("db::pool")
                    && matches!(
                        event.body.get("level").and_then(|v| v.as_str()),
                        Some("info")
                    )
            },
        ))
        .build();
    let sibling = Sibling::default();
    let translator = Translator::new();
    let emit = || {
        let record = || tracing::info!(target: "db::pool", "connected");
        let request = tracing::info_span!("request", request_id = tracing::field::Empty);
        request.record("request_id", "r1");
        record();
        {
            let _emitter = emitter.bind();
            let _request = request.enter();
            let session = tracing::info_span!("session", user_id = tracing::field::Empty);
            session.record("user_id", 42);
            let _session = session.enter();
            record();
            tracing::debug!(target: "db::pool", "debug");
            tracing::warn!(target: "other::pool", "warning");
            tracing::info!(name: "db.query", target: "db::pool", "read");
        }
        assert_eq!(sibling.spans.swap(0, Ordering::Relaxed), 2);
        assert_eq!(sibling.updates.swap(0, Ordering::Relaxed), 2);
        assert_eq!(sibling.events.swap(0, Ordering::Relaxed), 5);
        let events = memory.take();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].name, "log");
        assert_eq!(events[0].source.get_str("component").unwrap(), "db::pool");
        assert_eq!(events[0].body["user_id"], 42);
        assert!(!events[0].body.contains_key("request_id"));
    };
    with_default(
        registry().with(translator.layer()).with(sibling.clone()),
        emit,
    );
    with_default(
        registry().with(sibling.clone()).with(translator.layer()),
        emit,
    );
}

#[test]
fn explicit_names_and_raw_targets_are_independent() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let subscriber = registry().with(Translator::new().layer());
    with_default(subscriber, || {
        let _emitter = emitter.bind();
        tracing::info!(target: "sqlx::pool", "ready");
        tracing::info!(name: "acquire", target: "sqlx::pool", duration_ms = 12);
        tracing::info!(name: "sqlx::pool::release", target: "sqlx::pool", "released");
        tracing::info!(name: "sqlx.pool", target: "sqlx::pool", "closed");
        tracing::info!(name: "sqlx.pool.acquire", target: "unrelated", "opened");
    });
    let events = memory.take();
    assert_eq!(
        events.iter().map(|e| e.name.as_ref()).collect::<Vec<_>>(),
        [
            "log",
            "acquire",
            "sqlx::pool::release",
            "sqlx.pool",
            "sqlx.pool.acquire"
        ]
    );
    assert!(
        events[..4]
            .iter()
            .all(|e| e.source.get_str("component") == Some("sqlx::pool"))
    );
    assert_eq!(events[4].source.get_str("component").unwrap(), "unrelated");
    assert_eq!(events[1].body["duration_ms"], 12);
    assert!(
        events[0]
            .source
            .get_str("code_location")
            .unwrap()
            .starts_with(concat!(file!(), ":"))
    );
}

#[test]
fn events_inherit_span_fields_with_the_nearest_value_taking_precedence() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let subscriber = registry().with(Translator::new().layer());
    with_default(subscriber, || {
        let _emitter = emitter.bind();
        let _request = tracing::info_span!(
            "request",
            request_id = "r1",
            order = 1,
            tenant = "root",
            level = "info"
        )
        .entered();
        let _detail =
            tracing::debug_span!("detail", order = 2, region = "eu", message = "scope").entered();
        assert!(memory.take().is_empty());
        tracing::warn!(target: "db", tenant = "event", attempt = 2);
        monotelemetry::event!("app.finished");
    });
    let events = memory.take();
    assert_eq!(events.len(), 4);
    assert_eq!(events[0].name, "log");
    assert_eq!(events[1].name, "app.finished");
    assert_eq!(events[2].name, "span");
    assert_eq!(events[2].body["span_name"], "detail");
    assert_eq!(events[3].name, "span");
    assert_eq!(events[3].body["span_name"], "request");
    assert_eq!(events[3].body["attributes"]["level"], "info");
    assert!(events[3].time <= events[2].time);
    assert!(events[2].time <= events[0].time);
    for event in &events {
        assert!(event.context.get("span_id").is_none());
        assert!(event.context.get("trace_id").is_none());
        assert!(!event.body.contains_key("parent_span_id"));
        assert!(!event.body.contains_key("links"));
    }
    assert_eq!(events[0].context, events[2].context);
    assert_eq!(events[2].context, events[3].context);
    assert!(events[2].body["duration_s"].as_f64().unwrap() >= 0.0);
    assert_eq!(events[2].body["attributes"]["order"], 2);
    let body = &events[0].body;
    assert_eq!(body["request_id"], "r1");
    assert_eq!(body["level"], "warn");
    assert_eq!(body["order"], 2);
    assert_eq!(body["region"], "eu");
    assert_eq!(body["tenant"], "event");
    assert!(!body.contains_key("message"));
    assert!(events[1].body.is_empty());
}

#[test]
fn explicit_span_kind_and_status_survive_capture() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    with_default(registry().with(Translator::new().layer()), || {
        let _scope = emitter.bind();
        let span = tracing::info_span!(
            "db.query",
            otel.kind = "client",
            otel.status_code = tracing::field::Empty,
            otel.status_message = tracing::field::Empty,
            rows = 0,
        );
        span.record("otel.status_code", "ERROR");
        span.record("otel.status_message", "missing table");
    });
    let events = memory.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "span");
    assert_eq!(events[0].body["kind"], "client");
    assert_eq!(events[0].body["attributes"], serde_json::json!({"rows": 0}));
    assert_eq!(events[0].body["status"], "error");
    assert_eq!(events[0].body["status_message"], "missing table");
}

#[test]
fn instrumented_work_inherits_scope_when_no_local_scope_is_bound() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    with_default(registry().with(Translator::new().layer()), || {
        let request = {
            let _scope = emitter.scope().with("request_id", "R1").enter();
            tracing::info_span!("request")
        };
        let _guard = request.enter();
        let _child = tracing::info_span!("db.query").entered();
        tracing::warn!("slow query");
        Scope::suppress(|| tracing::warn!("suppressed"));
        {
            let _scope = Scope::default().with_emitter(&Emitter::default()).enter();
            tracing::info!("disabled");
        }
        tracing::info!(parent: None, "detached");
        let detached = tracing::info_span!(parent: None, "detached", rows = tracing::field::Empty);
        let _scope = emitter.scope().with("request_id", "R2").enter();
        tracing::info!("local");
        detached.record("rows", 42);
        tracing::info!(parent: &detached, "finished");
    });
    let events = memory.take();
    assert_eq!(events.len(), 5);
    for (index, event) in events.iter().enumerate() {
        let expected = if matches!(index, 1 | 2) { "R2" } else { "R1" };
        assert_eq!(event.context.get("request_id"), Some(expected));
    }
    assert_eq!(events[0].body["message"], "slow query");
    assert_eq!(events[1].body["message"], "local");
    assert_eq!(events[2].body["rows"], 42);
}

#[test]
fn inherited_fields_follow_the_event_parent() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let subscriber = registry().with(Translator::new().layer());
    with_default(subscriber, || {
        let _emitter = emitter.bind();
        let parent = tracing::info_span!("request", request_id = "r1");
        let _other = tracing::info_span!("worker", worker_id = 2).entered();
        tracing::info!(parent: &parent, "started");
        parent.record("request_id", "r2");
        tracing::info!(parent: &parent, "finished");
        tracing::info!(parent: None, "detached");
    });
    let events = memory.take();
    assert_eq!(events.len(), 5);
    assert_eq!(events[4].body["attributes"]["request_id"], "r2");
    assert_eq!(events[0].context, events[4].context);
    assert_eq!(events[1].context, events[4].context);
    assert!(events[2].context.get("span_id").is_none());
    let events = &events[..3];
    assert_eq!(events[0].body["request_id"], "r1");
    assert_eq!(events[1].body["request_id"], "r2");
    assert!(!events[2].body.contains_key("request_id"));
    assert!(events.iter().all(|e| !e.body.contains_key("worker_id")));
}

#[test]
fn tracing_keeps_the_application_span_id() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let subscriber = registry().with(Translator::new().layer());
    with_default(subscriber, || {
        let _scope = emitter.scope().with("span_id", "local").enter();
        let _request = tracing::info_span!("request").entered();
        tracing::warn!("missing");
    });
    let events = memory.take();
    assert_eq!(events.len(), 2);
    for event in events {
        assert_eq!(event.context.get("span_id"), Some("local"));
    }
}

#[test]
fn suppressed_span_updates_clear_stale_values_without_formatting() {
    struct Suppressed;
    impl fmt::Debug for Suppressed {
        fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
            panic!("a suppressed field was formatted");
        }
    }
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let subscriber = registry().with(Translator::new().layer());
    with_default(subscriber, || {
        let _emitter = emitter.bind();
        let span = tracing::info_span!("checkout", order = "A", keep = "yes");
        let _enter = span.enter();
        {
            let _scope = Scope::default().with_emitter(&Emitter::default()).enter();
            span.record("order", tracing::field::debug(Suppressed));
        }
        tracing::info!(target: "shop::orders", "finished");
    });
    let events = memory.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].name, "span");
    assert_eq!(events[1].body["attributes"]["keep"], "yes");
    assert!(events[1].body["attributes"].get("order").is_none());
    assert_eq!(events[0].name, "log");
    assert_eq!(
        events[0].source.get_str("component").unwrap(),
        "shop::orders"
    );
    assert_eq!(events[0].body["keep"], "yes");
    assert!(!events[0].body.contains_key("order"));
}

#[test]
fn failing_formatter_does_not_discard_other_fields() {
    struct Broken;

    impl fmt::Debug for Broken {
        fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
            Err(fmt::Error)
        }
    }

    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let _guard = emitter.bind();
    with_default(registry().with(Translator::new().layer()), || {
        tracing::info!(bad = ?Broken, large = u128::MAX, small = -1_i128);
    });
    let events = memory.take();
    assert!(events[0].body["bad"].is_null());
    assert_eq!(events[0].body["large"], u128::MAX.to_string());
    assert_eq!(events[0].body["small"], -1);
}

#[test]
fn explicit_parents_and_partial_bindings_keep_the_span_destination() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    with_default(registry().with(Translator::new().layer()), || {
        let request = {
            let _scope = emitter.scope().with("request_id", "R1").enter();
            tracing::info_span!(
                "request",
                count = 1,
                otel.kind = "server",
                otel.name = "read"
            )
        };
        tracing::info!(parent: &request, "explicit");
        let _entered = request.enter();
        let _fields = Scope::current().with("step", "parse").enter();
        request.record("count", 2);
        tracing::info!("inside");
    });
    let events = memory.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].body["message"], "explicit");
    assert_eq!(events[1].context.get("request_id"), Some("R1"));
    assert_eq!(events[1].context.get("step"), Some("parse"));
    assert_eq!(events[1].body["count"], 2);
    assert!(!events[1].body.contains_key("otel.kind"));
    assert!(!events[1].body.contains_key("otel.name"));
    assert_eq!(events[2].body["span_name"], "read");
    assert_eq!(events[2].body["kind"], "server");
}
