use std::time::Instant;

use daymark::Emitter;
use daymark::Level;
use daymark::TerminalSink;
use serde::Serialize;

#[derive(Serialize)]
struct Stats {
    rows: u64,
    read_bytes: u64,
}

fn main() {
    let terminal = TerminalSink::new().show_resource(true);
    let emitter = Emitter::builder()
        .resource("service", "query")
        .resource("instance_id", "api-0")
        .events(terminal.clone())
        .logs(Level::Warn, terminal)
        .build();

    let query = emitter
        .context()
        .with("tenant_id", "acme")
        .with("query_id", "q42")
        .child("root");
    query.run(|| {
        let started = Instant::now();
        daymark::event!("query.started", route = "/queries/{id}");
        daymark::debug!("query.plan", plan = format_args!("scan {}", 7));
        daymark::warn!(
            "storage.retry",
            attempt = 1,
            error = { type: "Timeout", retryable: true },
        );
        let stats = Stats {
            rows: 1024,
            read_bytes: 8192,
        };
        daymark::event!(
            "query.finished",
            outcome = "ok",
            duration_s = started.elapsed().as_secs_f64(),
            stats,
            http.method = "GET",
            http.status = 200u16,
        );
    });
}
