use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use monotelemetry::Emitter;
use monotelemetry::MemorySink;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry_tracing::Level;
use monotelemetry_tracing::Translator;
use tracing::Subscriber;
use tracing::subscriber::with_default;
use tracing_subscriber::Layer;
use tracing_subscriber::layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry;

#[test]
fn only_selected_source_levels_are_forwarded() {
    let memory = MemorySink::new();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let subscriber = registry().with(
        Translator::new()
            .filter(|_, level| matches!(level, Level::TRACE | Level::WARN))
            .layer(),
    );
    with_default(subscriber, || {
        emitter.scope().run(|| {
            tracing::trace!("trace");
            tracing::debug!("debug");
            tracing::info!("info");
            tracing::warn!("warn");
            tracing::error!("error");
            tracing::warn!(name: "failed", target: "game", level = 42, message = "no moves");
            monotelemetry::event!("order.paid");
        });
    });
    let events = memory.take();
    assert_eq!(events.len(), 4);
    assert_eq!(events[0].body["level"], "trace");
    assert_eq!(events[1].body["level"], "warn");
    assert_eq!(events[2].name, "failed");
    assert_eq!(events[2].resource.get("source"), Some("game"));
    assert_eq!(events[2].body["level"], "warn");
    assert_eq!(events[2].body["message"], "no moves");
    assert_eq!(events[3].name, "order.paid");
    assert!(!events[3].body.contains_key("level"));
}

#[test]
fn the_translator_does_not_filter_sibling_layers() {
    #[derive(Clone, Default)]
    struct Sibling(Arc<AtomicUsize>);

    impl<S: Subscriber> Layer<S> for Sibling {
        fn on_event(&self, _: &tracing::Event<'_>, _: layer::Context<'_, S>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let memory = MemorySink::new();
    let emitter = Emitter::builder()
        .sink(memory.clone().filter(|name| name == "log.record"))
        .build();
    let sibling = Sibling::default();
    let translator =
        Translator::new().filter(|target, level| target == "db::pool" && level == Level::INFO);
    let emit = || {
        let record = || tracing::info!(target: "db::pool", "connected");
        record();
        emitter.scope().run(|| {
            let _span = tracing::info_span!("session", user_id = 42).entered();
            record();
            tracing::debug!(target: "db::pool", "debug");
            tracing::warn!(target: "other::pool", "warning");
        });
        assert_eq!(sibling.0.swap(0, Ordering::Relaxed), 4);
        let events = memory.take();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].name, "log.record");
        assert_eq!(events[0].resource.get("source"), Some("db::pool"));
        assert!(!events[0].body.contains_key("user_id"));
    };
    with_default(
        registry()
            .with(translator.clone().layer())
            .with(sibling.clone()),
        emit,
    );
    with_default(
        registry().with(sibling.clone()).with(translator.layer()),
        emit,
    );
}

#[test]
fn explicit_names_and_raw_targets_are_independent() {
    let memory = MemorySink::new();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let translator =
        Translator::new().filter(|target, level| target == "sqlx::pool" && level == Level::INFO);
    let subscriber = registry().with(translator.layer());
    with_default(subscriber, || {
        emitter.scope().run(|| {
            tracing::info!(target: "sqlx::pool", "ready");
            tracing::info!(name: "acquire", target: "sqlx::pool", duration_ms = 12);
            tracing::info!(name: "sqlx::pool::release", target: "sqlx::pool", "released");
            tracing::info!(name: "sqlx.pool", target: "sqlx::pool", "closed");
            tracing::info!(name: "sqlx.pool.acquire", target: "unrelated", "ignored");
            tracing::warn!(target: "sqlx::pool", "ignored");
        });
    });
    let events = memory.take();
    assert_eq!(
        events.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
        ["log.record", "acquire", "sqlx::pool::release", "sqlx.pool"]
    );
    assert!(
        events
            .iter()
            .all(|e| e.resource.get("source") == Some("sqlx::pool"))
    );
    assert_eq!(events[1].body["duration_ms"], 12);
    assert!(
        events[0]
            .resource
            .get("location")
            .unwrap()
            .starts_with(concat!(file!(), ":"))
    );
}

#[test]
fn span_fields_are_opt_in_and_never_override_event_fields() {
    let memory = MemorySink::new();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let translator =
        Translator::new().filter(|target, level| target == "db" && level == Level::WARN);
    let subscriber = registry().with(translator.with_span_fields().layer());
    with_default(subscriber, || {
        emitter.scope().run(|| {
            let _request =
                tracing::info_span!("request", order = 1, tenant = "root", level = "info")
                    .entered();
            let _detail =
                tracing::debug_span!("detail", order = 2, region = "eu", message = "scope")
                    .entered();
            tracing::warn!(target: "db", tenant = "event", attempt = 2);
            monotelemetry::event!("app.finished");
        });
    });
    let events = memory.take();
    assert_eq!(events.len(), 2);
    let body = &events[0].body;
    assert_eq!(body["level"], "warn");
    assert_eq!(body["order"], 2);
    assert_eq!(body["region"], "eu");
    assert_eq!(body["tenant"], "event");
    assert!(!body.contains_key("message"));
    assert!(events[1].body.is_empty());
}

#[test]
fn suppressed_span_updates_clear_stale_values_without_formatting() {
    struct Suppressed;
    impl fmt::Debug for Suppressed {
        fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
            panic!("a suppressed field was formatted");
        }
    }
    let memory = MemorySink::new();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let subscriber = registry().with(Translator::new().with_span_fields().layer());
    with_default(subscriber, || {
        emitter.scope().run(|| {
            let span = tracing::info_span!("checkout", order = "A", keep = "yes");
            let _enter = span.enter();
            Scope::default().run(|| {
                span.record("order", tracing::field::debug(Suppressed));
            });
            tracing::info!(target: "shop::orders", "finished");
        });
    });
    let events = memory.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "log.record");
    assert_eq!(events[0].resource.get("source"), Some("shop::orders"));
    assert_eq!(events[0].body["keep"], "yes");
    assert!(!events[0].body.contains_key("order"));
}
