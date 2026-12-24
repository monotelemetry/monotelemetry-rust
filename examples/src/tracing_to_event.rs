use monotelemetry::Emitter;
use monotelemetry::Sink;
use monotelemetry::TerminalSink;
use monotelemetry::Value;
use monotelemetry_tracing::Translator;

fn acquire() {
    let _span = tracing::info_span!("acquire", pool = "orders").entered();
    tracing::debug!(target: "sqlx::pool", "checking idle connections");
    tracing::warn!(name: "retry", target: "sqlx::pool", attempt = 2, "pool saturated");
}

fn main() {
    Translator::new().install().unwrap();
    let emitter = Emitter::builder()
        .source("service", "gateway")
        .sink(TerminalSink::new().filter(|event| {
            !matches!(event.body.get("level"), Some(Value::Str("debug" | "trace")))
        }))
        .build();
    emitter.scope().with("request_id", "req-1").run_sync(|| {
        acquire();
        monotelemetry::event!("order.started", order_id = 42);
    });
}
