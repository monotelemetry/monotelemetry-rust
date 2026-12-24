use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::http::StatusCode;
use axum::routing::post;
use monotelemetry::Emitter;
use monotelemetry::MemorySink;
use monotelemetry_scopedb::ScopeDbSink;
use monotelemetry_scopedb::scopedb_client::AppendDeliveryOutcome;
use monotelemetry_scopedb::scopedb_client::AppendFailurePolicy;
use monotelemetry_scopedb::scopedb_client::Client;
use monotelemetry_scopedb::scopedb_client::Table;
use serde_json::Value;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::mpsc;

async fn receiver() -> (Table, mpsc::UnboundedReceiver<Vec<Value>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let app = Router::new().route(
        "/v1/catalog/databases/analytics/schemas/app/tables/events/ingest",
        post(move |body: Bytes| async move {
            let data = zstd::decode_all(&body[..]).unwrap();
            let rows: Vec<Value> = serde_json::Deserializer::from_slice(&data)
                .into_iter()
                .collect::<Result<_, _>>()
                .unwrap();
            let count = rows.len();
            let name = rows[0]["name"].as_str().unwrap().to_owned();
            tx.send(rows).unwrap();
            match name.as_str() {
                "refused" => (
                    StatusCode::BAD_REQUEST,
                    r#"{"error":{"code":"bad_request","message":"invalid"}}"#.to_owned(),
                ),
                "unknown" => (StatusCode::BAD_GATEWAY, String::new()),
                "timeout" => std::future::pending().await,
                _ => (
                    StatusCode::OK,
                    json!({"num_rows_inserted": count}).to_string(),
                ),
            }
        }),
    );
    tokio::spawn(axum::serve(listener, app).into_future());
    let table = Client::builder(format!("http://{addr}"))
        .build()
        .unwrap()
        .table("events")
        .with_database("analytics")
        .with_schema("app");
    (table, rx)
}

#[tokio::test]
async fn writes_typed_events_and_isolates_oversized_integers() {
    let (table, mut received) = receiver().await;
    let sink = ScopeDbSink::new(table).unwrap();
    let memory = MemorySink::new();
    let scope = Emitter::builder()
        .source("service", "comments")
        .sink(sink.clone())
        .sink(memory.clone())
        .build()
        .scope()
        .with("post_id", "P42");
    scope.run_sync(|| {
        monotelemetry::event!("comment.posted", count = 1, level = "owner");
        let stats = json!({"score": 0.125, "delta": -2, "ids": [7, u64::MAX]});
        monotelemetry::event!("comment.ranked", stats, id = u64::MAX, max = i64::MAX);
    });
    let report = sink.flush().await.unwrap();
    assert_eq!(report.outcome, AppendDeliveryOutcome::Succeeded);
    assert_eq!(report.committed_rows, 2);
    let rows = received.try_recv().unwrap();
    let originals = memory.take();
    assert_eq!(rows[0], serde_json::to_value(&originals[0]).unwrap());
    assert_eq!(rows[0]["source"]["service"], "comments");
    assert_eq!(rows[0]["context"]["post_id"], "P42");
    assert_eq!(
        rows[1]["body"],
        json!({
            "id": u64::MAX.to_string(),
            "max": i64::MAX,
            "stats": {"score": 0.125, "delta": -2, "ids": [7, u64::MAX.to_string()]}
        })
    );
    assert_eq!(originals[1].body["stats"]["ids"][1], u64::MAX);
    assert_eq!(sink.shutdown().await.unwrap().accepted_rows, 0);
}

#[tokio::test]
async fn drains_when_the_last_sink_leaves_a_synchronous_thread() {
    let (table, mut received) = receiver().await;
    std::thread::spawn(move || {
        let sink = ScopeDbSink::new(table).unwrap();
        let emitter = Emitter::builder().sink(sink).build();
        emitter.scope().run_sync(|| monotelemetry::event!("last"));
    })
    .join()
    .unwrap();
    let rows = tokio::time::timeout(Duration::from_secs(3), received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rows[0]["name"], "last");
}

#[tokio::test]
async fn reports_losses_without_replaying_ambiguous_batches_or_stopping() {
    let (table, mut received) = receiver().await;
    let sink = ScopeDbSink::new(table).unwrap();
    let scope = Emitter::builder().sink(sink.clone()).build().scope();
    scope.run_sync(|| monotelemetry::event!("refused"));
    let refused = sink.flush().await.unwrap();
    assert_eq!(refused.failed_rows, 1);
    assert_eq!(refused.ambiguous_rows, 0);
    scope.run_sync(|| monotelemetry::event!("unknown"));
    let unknown = sink.flush().await.unwrap();
    assert_eq!(unknown.outcome, AppendDeliveryOutcome::Ambiguous);
    assert_eq!(unknown.ambiguous_rows, 1);
    assert_eq!(unknown.retries, 0);
    scope.run_sync(|| monotelemetry::event!("ok"));
    let report = sink.shutdown().await.unwrap();
    assert_eq!(report.committed_rows, 1);
    assert_eq!(report, sink.clone().shutdown().await.unwrap());
    for name in ["refused", "unknown", "ok"] {
        assert_eq!(received.try_recv().unwrap()[0]["name"], name);
    }
    assert!(received.try_recv().is_err());
    scope.run_sync(|| monotelemetry::event!("too.late"));
    let stats = sink.stats();
    assert_eq!(stats.failed_rows, 1);
    assert_eq!(stats.ambiguous_rows, 1);
    assert_eq!(stats.committed_rows, 1);
    assert_eq!(stats.dropped_by_reason.closed, 1);
}

#[tokio::test]
async fn bounds_pending_bytes_and_finishes_after_a_cancelled_shutdown() {
    let (table, mut received) = receiver().await;
    let sink = ScopeDbSink::from_builder(
        table
            .append_stream()
            .failure_policy(AppendFailurePolicy::Continue)
            .max_batch_rows(1)
            .max_buffered_bytes(1024)
            .attempt_timeout(Duration::from_millis(400)),
    )
    .unwrap();
    let scope = Emitter::builder().sink(sink.clone()).build().scope();
    scope.run_sync(|| {
        monotelemetry::event!("timeout", data = "x".repeat(600));
        monotelemetry::event!("overflow", data = "x".repeat(600));
        monotelemetry::event!("too.large", data = "x".repeat(1024));
    });
    let drops = sink.stats().dropped_by_reason;
    assert_eq!(drops.buffer_full, 1);
    assert_eq!(drops.record_too_large, 1);
    let wait = tokio::time::timeout(Duration::from_millis(10), sink.shutdown()).await;
    assert!(wait.is_err());
    let report = sink.shutdown().await.unwrap();
    assert_eq!(report.dropped_rows, 2);
    assert_eq!(report.ambiguous_rows, 1);
    assert_eq!(report.retries, 0);
    assert_eq!(received.try_recv().unwrap()[0]["name"], "timeout");
    assert_eq!(sink.stats().pending_rows, 0);
}
