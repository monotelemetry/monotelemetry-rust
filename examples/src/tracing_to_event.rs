use monotelemetry::Emitter;
use monotelemetry::TerminalSink;
use monotelemetry_tracing::Level;
use monotelemetry_tracing::Translator;

fn acquire() {
    let _span = tracing::info_span!("acquire", pool = "orders").entered();
    tracing::debug!(target: "sqlx::pool", "checking idle connections");
    tracing::warn!(name: "retry", target: "sqlx::pool", attempt = 2, "pool saturated");
}

fn main() {
    Translator::new()
        .filter(|target, level| {
            target == "sqlx::pool" && matches!(level, Level::WARN | Level::ERROR)
        })
        .with_span_fields()
        .install()
        .unwrap();
    let emitter = Emitter::builder()
        .resource("service", "gateway")
        .sink(TerminalSink::new())
        .build();
    emitter.context().with("request_id", "req-1").run(|| {
        acquire();
        monotelemetry::event!("order.started", order_id = 42);
    });
}
