// Copyright 2026 MonoTelemetry Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::http::Method;
use axum::http::StatusCode;
use axum::http::Uri;
use axum::routing::post;
use monotelemetry::Emitter;
use monotelemetry::MemorySink;
use monotelemetry_propagation::TraceIdSink;
use monotelemetry_scopedb::ScopeDBSink;
use monotelemetry_scopedb::scopedb_client::AppendDeliveryOutcome;
use monotelemetry_scopedb::scopedb_client::CatalogTable;
use monotelemetry_scopedb::scopedb_client::Client;
use monotelemetry_scopedb::scopedb_client::Table;
use opentelemetry::Context;
use opentelemetry::trace::SpanContext;
use opentelemetry::trace::SpanId;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry::trace::TraceFlags;
use opentelemetry::trace::TraceId;
use opentelemetry::trace::TraceState;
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
                "timeout" => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    (StatusCode::BAD_GATEWAY, String::new())
                }
                _ => (
                    StatusCode::OK,
                    json!({"num_rows_inserted": count}).to_string(),
                ),
            }
        }),
    );
    tokio::spawn(axum::serve(listener, app).into_future());
    let catalog: CatalogTable = serde_json::from_str(include_str!("../catalog.json")).unwrap();
    let table = Client::builder(format!("http://{addr}"))
        .build()
        .unwrap()
        .table(catalog.name)
        .with_database("analytics")
        .with_schema("app");
    (table, rx)
}

#[tokio::test]
async fn sends_active_trace_ids_without_overwriting_explicit_context() {
    let (table, mut received) = receiver().await;
    let sink = ScopeDBSink::new(table).unwrap();
    let scope = Emitter::builder()
        .sink(TraceIdSink::new(sink.clone()))
        .build()
        .scope();
    {
        let span = SpanContext::new(
            TraceId::from(42_u128),
            SpanId::from(7_u64),
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        let _guard = Context::new().with_remote_span_context(span).attach();
        {
            let _scope = scope.enter();
            monotelemetry::event!("comment.posted");
        }
        {
            let _scope = scope.with("trace_id", "own").enter();
            monotelemetry::event!("comment.hidden");
        }
    }
    {
        let _scope = scope.enter();
        monotelemetry::event!("comment.restored");
    }
    sink.shutdown().await.unwrap();
    assert_eq!(sink.stats().committed_rows, 3);
    let rows = received.try_recv().unwrap();
    assert_eq!(
        rows[0]["context"],
        json!({"trace_id": "0000000000000000000000000000002a"})
    );
    assert_eq!(rows[1]["context"], json!({"trace_id": "own"}));
    assert_eq!(rows[2]["context"], json!({}));
}

#[tokio::test]
async fn writes_typed_events_and_isolates_oversized_integers() {
    let (table, mut received) = receiver().await;
    let sink = ScopeDBSink::new(table).unwrap();
    let memory = MemorySink::new();
    let scope = Emitter::builder()
        .source("service", "comments")
        .sink(sink.clone())
        .sink(memory.clone())
        .build()
        .scope()
        .with("post_id", "P42");
    {
        let _scope = scope.enter();
        monotelemetry::event!("comment.posted", count = 1, role = "owner");
        let stats = json!({"score": 0.125, "delta": -2, "ids": [7, u64::MAX]});
        monotelemetry::event!("comment.ranked", stats, id = u64::MAX, max = i64::MAX);
    }
    sink.flush().await.unwrap();
    let report = sink.stats().last_report.unwrap();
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
    sink.shutdown().await.unwrap();
    assert_eq!(sink.stats().last_report.unwrap().accepted_rows, 0);
}

#[tokio::test]
async fn reports_a_missing_table_without_creating_it() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut requests) = mpsc::unbounded_channel();
    let app = Router::new().fallback(move |method: Method, uri: Uri| async move {
        tx.send((method, uri)).unwrap();
        (
            StatusCode::NOT_FOUND,
            r#"{"error":{"code":"not_found","message":"missing table"}}"#,
        )
    });
    tokio::spawn(axum::serve(listener, app).into_future());
    let table = Client::builder(format!("http://{addr}"))
        .build()
        .unwrap()
        .table("missing");
    let sink = ScopeDBSink::new(table).unwrap();
    let emitter = Emitter::builder().sink(sink.clone()).build();
    monotelemetry::event!(emitter, "comment.posted");
    sink.shutdown().await.unwrap_err();
    let report = sink.stats().last_report.unwrap();
    assert_eq!(report.failed_rows, 1);
    assert_eq!(report.committed_rows, 0);
    let failure = sink.stats().last_failure.unwrap();
    assert_eq!(failure.error.http_status(), Some(StatusCode::NOT_FOUND));
    let (method, uri) = requests.try_recv().unwrap();
    assert_eq!(method, Method::POST);
    assert!(uri.path().ends_with("/tables/missing/ingest"));
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn drains_when_the_last_sink_leaves_a_synchronous_thread() {
    let (table, mut received) = receiver().await;
    std::thread::spawn(move || {
        let sink = ScopeDBSink::new(table).unwrap();
        let emitter = Emitter::builder().sink(sink).build();
        monotelemetry::event!(emitter, "last");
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
    let sink = ScopeDBSink::new(table).unwrap();
    let emitter = Emitter::builder().sink(sink.clone()).build();
    monotelemetry::event!(emitter, "refused");
    sink.flush().await.unwrap_err();
    let refused = sink.stats().last_report.unwrap();
    assert_eq!(refused.failed_rows, 1);
    assert_eq!(refused.ambiguous_rows, 0);
    monotelemetry::event!(emitter, "unknown");
    sink.flush().await.unwrap_err();
    let unknown = sink.stats().last_report.unwrap();
    assert_eq!(unknown.outcome, AppendDeliveryOutcome::Ambiguous);
    assert_eq!(unknown.ambiguous_rows, 1);
    assert_eq!(unknown.retries, 0);
    monotelemetry::event!(emitter, "ok");
    sink.shutdown().await.unwrap();
    sink.clone().shutdown().await.unwrap();
    for name in ["refused", "unknown", "ok"] {
        assert_eq!(received.try_recv().unwrap()[0]["name"], name);
    }
    assert!(received.try_recv().is_err());
    monotelemetry::event!(emitter, "too.late");
    let stats = sink.stats();
    assert_eq!(stats.failed_rows, 1);
    assert_eq!(stats.ambiguous_rows, 1);
    assert_eq!(stats.committed_rows, 1);
    assert_eq!(stats.dropped_by_reason.closed, 1);
}

#[tokio::test]
async fn bounds_pending_bytes_and_finishes_after_a_cancelled_shutdown() {
    let (table, mut received) = receiver().await;
    let sink = ScopeDBSink::new(table).unwrap();
    let emitter = Emitter::builder().sink(sink.clone()).build();
    {
        let _emitter = emitter.bind();
        monotelemetry::event!("timeout", data = "x".repeat(4 * 1024 * 1024));
        monotelemetry::event!("overflow", data = "x".repeat(4 * 1024 * 1024));
        monotelemetry::event!("too.large", data = "x".repeat(8 * 1024 * 1024));
    }
    let drops = sink.stats().dropped_by_reason;
    assert_eq!(drops.buffer_full, 1);
    assert_eq!(drops.record_too_large, 1);
    let wait = tokio::time::timeout(Duration::from_millis(10), sink.shutdown()).await;
    assert!(wait.is_err());
    sink.shutdown().await.unwrap_err();
    let report = sink.stats().last_report.unwrap();
    assert_eq!(report.dropped_rows, 2);
    assert_eq!(report.ambiguous_rows, 1);
    assert_eq!(report.retries, 0);
    assert_eq!(received.try_recv().unwrap()[0]["name"], "timeout");
    assert_eq!(sink.stats().pending_rows, 0);
}

#[tokio::test]
async fn a_full_stream_keeps_queued_events_and_drops_the_newest() {
    let (table, mut received) = receiver().await;
    let sink = ScopeDBSink::new(table).unwrap();
    let emitter = Emitter::builder().sink(sink.clone()).build();
    let rejected = 'filled: {
        let _emitter = emitter.bind();
        for index in 0_u64..8192 {
            monotelemetry::event!("queued", index);
            if sink.stats().dropped_by_reason.buffer_full > 0 {
                break 'filled index;
            }
        }
        panic!("stream did not fill");
    };
    assert!(rejected >= 2048);
    sink.shutdown().await.unwrap_err();
    let report = sink.stats().last_report.unwrap();
    assert_eq!(report.dropped_rows, 1);
    assert_eq!(report.committed_rows, rejected);
    let mut indices = Vec::new();
    while let Ok(batch) = received.try_recv() {
        assert!(batch.len() <= 256);
        for row in batch {
            indices.push(row["body"]["index"].as_u64().unwrap());
        }
    }
    indices.sort_unstable();
    assert!(indices.into_iter().eq(0..rejected));
}
