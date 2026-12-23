use std::time::Instant;

use monotelemetry::Emitter;
use monotelemetry::Sink;
use monotelemetry::TerminalSink;
use monotelemetry::event;
use serde::Serialize;

#[derive(Serialize)]
struct Stats {
    rows: u64,
    read_bytes: u64,
}

fn main() {
    Emitter::builder()
        .resource("service", "query")
        .resource("instance_id", "api-0")
        .sink(
            TerminalSink::new()
                .show_resource(true)
                .filter_name(|name| name != "query.plan"),
        )
        .build()
        .install()
        .unwrap();

    let query = monotelemetry::Scope::current()
        .with("tenant_id", "acme")
        .with("query_id", "q42");
    query.run(|| {
        let started = Instant::now();
        event!("query.started", route = "/queries/{id}");
        event!(
            "query.plan",
            level = "debug",
            plan = format_args!("scan {}", 7)
        );
        event!(
            "storage.retry",
            level = "warn",
            attempt = 1,
            error = { type: "Timeout", retryable: true },
        );
        let stats = Stats {
            rows: 1024,
            read_bytes: 8192,
        };
        event!(
            "query.finished",
            outcome = "ok",
            duration_s = started.elapsed().as_secs_f64(),
            stats,
            http = { method: "GET", status: 200u16 },
        );
    });
}
