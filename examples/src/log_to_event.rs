use monotelemetry::Emitter;
use monotelemetry::Sink;
use monotelemetry::TerminalSink;
use monotelemetry_log::Translator;

fn query() {
    log::debug!(target: "db::pool", "acquired connection");
    log::info!(target: "db::query", rows = 12u64, elapsed_s = 0.042f64; "executed query");
    log::debug!(target: "db::wire", "received packet");
}

fn main() {
    Translator::new().install().unwrap();
    let emitter = Emitter::builder()
        .source("service", "api")
        .sink(TerminalSink::new().filter(|event| {
            event.source.get("component").and_then(|v| v.as_str()) != Some("db::wire")
        }))
        .build();
    emitter.scope().with("request_id", "req-1").run(|| {
        query();
        monotelemetry::event!("order.loaded", order_id = 42);
    });
}
