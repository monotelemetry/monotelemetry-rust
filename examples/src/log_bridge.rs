use daymark::Emitter;
use daymark::TerminalSink;
use daymark_log::Level;
use daymark_log::LogBridge;

fn main() {
    LogBridge::new()
        .with_levels([Level::Debug, Level::Info])
        .install()
        .unwrap();
    let emitter = Emitter::builder()
        .resource("service", "api")
        .sink(TerminalSink::new())
        .build();
    emitter.context().with("request_id", "req-1").run(|| {
        log::debug!(target: "db::pool", "acquired connection");
        log::info!(target: "db::pool", rows = 12u64, elapsed_s = 0.042f64; "executed query");
    });
}
