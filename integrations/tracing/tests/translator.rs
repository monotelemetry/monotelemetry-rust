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

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::sink::FilterSink;
use monotelemetry::suppress;
use monotelemetry_test::Recorder;
use tracing::Subscriber;
use tracing::subscriber::with_default;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::LevelFilter;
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
    let subscriber = registry().with(monotelemetry_tracing::layer());
    with_default(subscriber, || {
        let _emitter = Scope::bind(emitter);
        tracing::trace!("trace");
        tracing::debug!("debug");
        tracing::info!("info");
        tracing::warn!("warn");
        let error = std::io::Error::other("offline");
        tracing::error!(reason = &error as &dyn std::error::Error, "error");
        tracing::warn!(name: "failed", target: "game", level = 42, message = "no moves");
        monotelemetry::event!("order.paid");
    });
    let events = memory.take();
    assert_eq!(events[4].body.get("reason").unwrap(), "offline");
    assert!(!events[4].source.contains_key("error_field"));
    assert_eq!(events.len(), 7);
    for (event, level) in events
        .iter()
        .zip(["trace", "debug", "info", "warn", "error"])
    {
        assert_eq!(event.body.get("level").unwrap(), level);
    }
    assert_eq!(events[5].name, "failed");
    assert_eq!(events[5].source.get("component").unwrap(), "game");
    assert_eq!(events[5].body.get("level").unwrap(), 42);
    assert_eq!(events[5].body.get("message").unwrap(), "no moves");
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
                event
                    .source
                    .get("component")
                    .is_some_and(|v| v == "db::pool")
                    && matches!(
                        event.body.get("level").and_then(|v| v.as_str()),
                        Some("info")
                    )
            },
        ))
        .build();
    let sibling = Sibling::default();
    let emit = || {
        let record = || tracing::info!(target: "db::pool", "connected");
        let request = tracing::info_span!("request", request_id = tracing::field::Empty);
        request.record("request_id", "r1");
        record();
        {
            let _emitter = Scope::bind(emitter.clone());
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
        assert_eq!(events[0].source.get("component").unwrap(), "db::pool");
        assert!(!events[0].body.contains_key("user_id"));
        assert!(!events[0].body.contains_key("request_id"));
    };
    with_default(
        registry()
            .with(monotelemetry_tracing::layer())
            .with(sibling.clone()),
        emit,
    );
    with_default(
        registry()
            .with(sibling.clone())
            .with(monotelemetry_tracing::layer()),
        emit,
    );
}

#[test]
fn explicit_names_and_raw_targets_are_independent() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let subscriber = registry().with(monotelemetry_tracing::layer());
    with_default(subscriber, || {
        let _emitter = Scope::bind(emitter);
        tracing::info!(target: "sqlx::pool", "ready");
        tracing::info!(name: "acquire", target: "sqlx::pool", duration_ms = 12);
        tracing::info!(name: "sqlx::pool::release", target: "sqlx::pool", "released");
        tracing::info!(name: "sqlx.pool", target: "sqlx::pool", "closed");
        tracing::info!(name: "sqlx.pool.acquire", target: "unrelated", "opened");
    });
    let events = memory.take();
    assert_eq!(
        events.iter().map(|e| e.name).collect::<Vec<_>>(),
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
            .all(|e| e.source.get("component").is_some_and(|v| v == "sqlx::pool"))
    );
    assert_eq!(events[4].source.get("component").unwrap(), "unrelated");
    assert_eq!(events[1].body.get("duration_ms").unwrap(), 12);
    assert!(
        events[0]
            .source
            .get("code_location")
            .and_then(|v| v.as_str())
            .unwrap()
            .starts_with(concat!(file!(), ":"))
    );
}

#[test]
fn close_hook_runs_after_name_filtering_and_before_event_filtering() {
    let events = Recorder::default();
    let emitter = Emitter::builder()
        .sink(FilterSink::by_event(events.clone(), |event| {
            event.name != "span" || event.context.get("operation") == Some("read")
        }))
        .build();
    let capture = monotelemetry_tracing::layer_with_close_hook(Some(emitter), |span, fields| {
        fields.insert("operation", span.metadata().name());
    });
    let _scope = Scope::bind(Context::current().with("job", "one"));
    with_default(registry().with(capture), || {
        drop(tracing::info_span!("write"));
        let _guard = tracing::info_span!("read").entered();
        tracing::info!("reading");
    });
    let records = events.take();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].context.get("operation"), None);
    assert_eq!(records[1].context.get("operation"), Some("read"));
    assert_eq!(records[1].context.get("job"), Some("one"));
    assert_eq!(Context::current().get("operation"), None);

    let emitter = Emitter::builder()
        .sink(FilterSink::by_name(events.clone(), |name| name != "span"))
        .build();
    let capture = monotelemetry_tracing::layer_with_close_hook(Some(emitter), |_, _| {
        panic!("filtered span reached the close hook");
    });
    with_default(registry().with(capture), || {
        drop(tracing::info_span!("filtered"))
    });
    assert!(events.take().is_empty());
}

#[test]
fn nested_span_fields_stay_on_their_own_completion_events() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let subscriber = registry().with(monotelemetry_tracing::layer());
    with_default(subscriber, || {
        let _emitter = Scope::bind(emitter);
        let _scope = Scope::bind(Context::current().with("file_id", "F42"));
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
    assert_eq!(events[2].body.get("span_name").unwrap(), "detail");
    assert_eq!(events[3].name, "span");
    assert_eq!(events[3].body.get("span_name").unwrap(), "request");
    assert_eq!(
        serde_json::json!(events[3].body.get("attributes").unwrap()),
        serde_json::json!({"request_id": "r1", "order": 1, "tenant": "root", "level": "info"})
    );
    assert!(events[3].time >= events[2].time);
    assert!(events[2].time >= events[1].time);
    for event in &events {
        assert_eq!(event.context.get("file_id"), Some("F42"));
        assert!(event.context.get("span_id").is_none());
        assert!(event.context.get("trace_id").is_none());
        assert!(!event.body.contains_key("parent_span_id"));
        assert!(!event.body.contains_key("links"));
    }
    assert_eq!(events[0].context, events[2].context);
    assert_eq!(events[2].context, events[3].context);
    assert!(events[2].body.get("duration_s").unwrap().as_f64().unwrap() >= 0.0);
    assert_eq!(
        serde_json::json!(events[2].body.get("attributes").unwrap()),
        serde_json::json!({"order": 2, "region": "eu", "message": "scope"})
    );
    let body = &events[0].body;
    assert_eq!(body.len(), 3);
    assert_eq!(body.get("level").unwrap(), "warn");
    assert_eq!(body.get("tenant").unwrap(), "event");
    assert_eq!(body.get("attempt").unwrap(), 2);
    assert!(events[1].body.is_empty());
}

#[test]
fn explicit_span_kind_and_status_survive_capture() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    with_default(registry().with(monotelemetry_tracing::layer()), || {
        let _scope = Scope::bind(emitter);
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
    assert_eq!(events[0].body.get("kind").unwrap(), "client");
    assert_eq!(
        serde_json::json!(events[0].body.get("attributes").unwrap()),
        serde_json::json!({"rows": 0})
    );
    assert_eq!(events[0].body.get("status").unwrap(), "error");
    assert_eq!(
        events[0].body.get("status_message").unwrap(),
        "missing table"
    );
}

#[test]
fn entering_a_span_does_not_restore_its_creation_scope() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let now = || {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as i64
    };
    with_default(registry().with(monotelemetry_tracing::layer()), || {
        let request = {
            let _emitter = Scope::bind(emitter.clone());
            let _scope = Scope::bind(Context::current().with("request_id", "R1"));
            tracing::info_span!("request")
        };
        {
            let _guard = request.enter();
            let _child = tracing::info_span!("db.query").entered();
            tracing::warn!("unbound");
            assert_eq!(Context::current().get("request_id"), None);
        }
        let _emitter = Scope::bind(emitter);
        let _scope = Scope::bind(Context::current().with("request_id", "R2"));
        let filtered = tracing::info_span!("filtered");
        {
            let _disabled = Scope::bind(Emitter::default());
            drop(filtered);
        }
        request.in_scope(|| tracing::info!("local"));
        suppress(|| tracing::warn!("suppressed"));
        let before_close = now();
        drop(request);
        let after_close = now();
        let events = memory.take();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].body.get("message").unwrap(), "local");
        assert_eq!(events[0].context.get("request_id"), Some("R2"));
        assert_eq!(events[1].name, "span");
        assert_eq!(events[1].context.get("request_id"), Some("R2"));
        assert!((before_close..=after_close).contains(&events[1].time));
        assert_eq!(Context::current().get("request_id"), Some("R2"));
    });
}

#[test]
fn tracing_keeps_the_application_span_id() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let subscriber = registry().with(monotelemetry_tracing::layer());
    with_default(subscriber, || {
        let _emitter = Scope::bind(emitter);
        let _scope = Scope::bind(Context::current().with("span_id", "local"));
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
fn span_fields_survive_creation_and_updates_under_a_log_only_emitter() {
    let memory = Recorder::default();
    let logs = Emitter::builder()
        .sink(FilterSink::by_name(memory.clone(), |name| name == "log"))
        .build();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let subscriber = registry().with(monotelemetry_tracing::layer().with_filter(LevelFilter::INFO));
    with_default(subscriber, || {
        let span = {
            let _logs = Scope::bind(logs);
            let span = tracing::info_span!("checkout", order = "A", keep = "yes");
            span.record("order", "B");
            span
        };
        let _emitter = Scope::bind(emitter);
        let _enter = span.entered();
        drop(tracing::debug_span!("excluded"));
        tracing::info!(target: "shop::orders", "finished");
    });
    let events = memory.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].name, "span");
    assert_eq!(events[1].body.get("attributes").unwrap()["keep"], "yes");
    assert_eq!(events[1].body.get("attributes").unwrap()["order"], "B");
    assert_eq!(events[0].name, "log");
    assert_eq!(events[0].source.get("component").unwrap(), "shop::orders");
    assert!(!events[0].body.contains_key("keep"));
    assert!(!events[0].body.contains_key("order"));
}

#[test]
fn logs_and_span_summaries_use_the_scope_active_at_emission() {
    let memory = Recorder::default();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let worker = Recorder::default();
    let other = Emitter::builder().sink(worker.clone()).build();
    with_default(registry().with(monotelemetry_tracing::layer()), || {
        let request = {
            let _emitter = Scope::bind(emitter);
            let _scope = Scope::bind(Context::current().with("request_id", "R1"));
            tracing::info_span!(
                "request",
                count = 1,
                otel.kind = "server",
                otel.name = "read"
            )
        };
        let _worker = Scope::bind(other);
        tracing::info!(parent: &request, "explicit");
        let _fields = Scope::bind(Context::current().with("step", "parse"));
        let request = request.entered();
        request.record("count", 2);
        tracing::info!("inside");
    });
    let events = worker.take();
    assert!(memory.take().is_empty());
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].body.get("message").unwrap(), "explicit");
    assert_eq!(events[1].context.get("request_id"), None);
    assert_eq!(events[1].context.get("step"), Some("parse"));
    for event in &events[..2] {
        assert!(!event.body.contains_key("count"));
        assert!(!event.body.contains_key("otel.kind"));
        assert!(!event.body.contains_key("otel.name"));
    }
    let span = &events[2];
    assert_eq!(span.name, "span");
    assert_eq!(span.context.get("request_id"), None);
    assert_eq!(span.context.get("step"), Some("parse"));
    assert_eq!(span.body.get("span_name").unwrap(), "read");
    assert_eq!(span.body.get("kind").unwrap(), "server");
    assert_eq!(span.body.get("attributes").unwrap()["count"], 2);
}

#[test]
fn each_layer_receives_the_span_summary_with_its_latest_fields() {
    let first = Recorder::default();
    let second = Recorder::default();
    let subscriber = registry()
        .with(monotelemetry_tracing::layer_for(
            Emitter::builder().sink(first.clone()).build(),
        ))
        .with(monotelemetry_tracing::layer_for(
            Emitter::builder().sink(second.clone()).build(),
        ));
    with_default(subscriber, || {
        let span = tracing::info_span!("upload", rows = 0);
        span.record("rows", 42);
    });
    for sink in [first, second] {
        let events = sink.take();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].body.get("attributes").unwrap()["rows"], 42);
    }
}
