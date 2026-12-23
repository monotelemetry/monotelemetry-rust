use monotelemetry::Emitter;
use monotelemetry::MemorySink;
use monotelemetry::Sink;
use monotelemetry_tracing::Level;
use monotelemetry_tracing::Translator;
use tracing_log::LogTracer;

#[test]
fn standalone_translation_filters_before_evaluation_and_accepts_forwarded_logs_once() {
    LogTracer::init().unwrap();
    Translator::new()
        .filter(|target, level| {
            matches!(target, "storage" | "storage::retry")
                && matches!(level, Level::INFO | Level::WARN)
        })
        .with_span_fields()
        .install()
        .unwrap();
    let memory = MemorySink::new();
    let emitter = Emitter::builder()
        .resource("service", "api")
        .sink(
            memory
                .clone()
                .filter(|name| matches!(name, "retry" | "log.record")),
        )
        .build();
    emitter.scope().with("request_id", "req-42").run(|| {
        let span = tracing::info_span!("session", tenant = "acme", phase = tracing::field::Empty);
        let _enter = span.enter();
        span.record("phase", "commit");
        let mut evaluations = 0;
        tracing::info!(name: "read", target: "storage", n = { evaluations += 1; evaluations });
        tracing::debug!(name: "retry", target: "storage", n = { evaluations += 1; evaluations });
        tracing::warn!(name: "retry", target: "other", n = { evaluations += 1; evaluations });
        tracing::warn!(name: "retry", target: "storage", attempt = 2, "retry");
        assert_eq!(evaluations, 0);
        assert!(!log::log_enabled!(target: "other", log::Level::Warn));
        assert!(log::log_enabled!(target: "storage", log::Level::Warn));
        assert!(log::log_enabled!(target: "storage::retry", log::Level::Warn));
        log::warn!(target: "storage::retry", "reconnect");
    });
    let events = memory.take();
    assert_eq!(events.len(), 2);
    for event in &events {
        assert_eq!(event.resource.get("service"), Some("api"));
        assert_eq!(event.context.get("request_id"), Some("req-42"));
        assert_eq!(event.body["level"], "warn");
        assert_eq!(event.body["tenant"], "acme");
        assert_eq!(event.body["phase"], "commit");
        let line = event
            .resource
            .get("location")
            .unwrap()
            .strip_prefix(concat!(file!(), ":"))
            .unwrap();
        assert!(line.parse::<u32>().is_ok());
        assert!(!event.body.contains_key("code.file.path"));
        assert!(!event.body.contains_key("code.line.number"));
        assert!(!event.body.contains_key("target"));
        assert!(!event.body.contains_key("callsite"));
    }
    assert_eq!(events[0].name, "retry");
    assert_eq!(events[0].resource.get("source"), Some("storage"));
    assert_eq!(events[1].name, "log.record");
    assert_eq!(events[1].resource.get("source"), Some("storage::retry"));
    assert_eq!(events[0].body["attempt"], 2);
    assert_eq!(events[0].body["message"], "retry");
    assert_eq!(events[1].body["message"], "reconnect");
}
