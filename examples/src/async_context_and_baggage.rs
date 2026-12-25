use std::time::Instant;

use monotelemetry::Baggage;
use monotelemetry::Emitter;
use monotelemetry::InScope;
use monotelemetry::JsonSink;
use monotelemetry::MemorySink;
use monotelemetry::Scope;
use monotelemetry_w3c::Propagator;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let output = MemorySink::new();
    let gateway = Emitter::builder()
        .source("service", "gateway")
        .sink((JsonSink::stdout(), output.clone()))
        .build();
    let worker = Emitter::builder()
        .source("service", "worker")
        .sink((JsonSink::stdout(), output.clone()))
        .build();

    let request = gateway
        .scope()
        .with("query_id", "q42")
        .with("session_id", "local");
    execute(worker).with_scope(request).await;

    let events = output.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].name, "query.started");
    assert_eq!(events[1].source["service"], "worker");
    assert_eq!(events[1].context.get("query_id"), Some("q42"));
    assert_eq!(events[1].context.get("partition_id"), Some("scan-7"));
    assert_eq!(events[1].context.get("session_id"), None);
    assert_eq!(events[2].context, events[0].context);
    assert_eq!(events[2].body["outcome"], "ok");
}

async fn execute(worker: Emitter) {
    let start = Instant::now();
    monotelemetry::event!("query.started");
    let propagation = Propagator::new(["query_id"]);
    let headers = propagation.inject(Scope::current().context());
    let remote = propagation.extract(
        &Baggage::new(),
        headers.baggage.as_deref(),
        headers.traceparent.as_deref(),
    );
    let scan = worker
        .scope()
        .with_context(remote)
        .with("partition_id", "scan-7");
    let result = tokio::spawn(read_partition().with_scope(scan)).await;
    let outcome = if result.is_ok() { "ok" } else { "failed" };
    monotelemetry::event!(
        "query.finished",
        outcome,
        duration_s = start.elapsed().as_secs_f64()
    );
}

async fn read_partition() {
    tokio::task::yield_now().await;
    let rows = 1024;
    let read_bytes = 8192;
    monotelemetry::event!("partition.read", rows, read_bytes);
}
