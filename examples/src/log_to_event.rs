use monotelemetry::Emitter;
use monotelemetry::TerminalSink;
use monotelemetry_log::Level;
use monotelemetry_log::Translator;

fn query() {
    log::debug!(target: "db::pool", "acquired connection");
    log::info!(target: "db::query", rows = 12u64, elapsed_s = 0.042f64; "executed query");
    log::debug!(target: "db::wire", "received packet");
}

fn main() {
    Translator::new()
        .filter(|target, level| match target {
            "db::pool" => matches!(level, Level::Debug | Level::Warn),
            "db::query" => level == Level::Info,
            _ => false,
        })
        .install()
        .unwrap();
    let emitter = Emitter::builder()
        .resource("service", "api")
        .sink(TerminalSink::new())
        .build();
    emitter.context().with("request_id", "req-1").run(|| {
        query();
        monotelemetry::event!("order.loaded", order_id = 42);
    });
}
