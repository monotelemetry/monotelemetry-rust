use daymark::Emitter;
use daymark::TerminalSink;
use daymark_tracing::Level;
use daymark_tracing::TracingBridge;

fn main() {
    TracingBridge::new()
        .with_levels([Level::TRACE, Level::INFO, Level::WARN])
        .install()
        .unwrap();
    let emitter = Emitter::builder()
        .resource("service", "gateway")
        .sink(TerminalSink::new())
        .build();
    emitter.context().with("request_id", "req-1").run(|| {
        let _span = tracing::info_span!("request", method = "POST", path = "/v1/orders").entered();
        tracing::trace!(target: "hyper::client", "sending request");
        tracing::info!(target: "hyper::client", status = 200u16, "upstream response received");
        tracing::warn!(target: "sqlx::pool", waited_s = 0.018f64, "connection pool saturated");
    });
}
