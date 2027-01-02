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

use std::iter;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::http::HeaderMap;
use axum::http::Method;
use axum::http::StatusCode;
use axum::http::Uri;
use axum::routing::post;
use monotelemetry::Context as EventContext;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::sink::MapSink;
use monotelemetry_scopedb::ScopeDBSink;
use monotelemetry_scopedb::scopedb_client::CatalogTable;
use monotelemetry_scopedb::scopedb_client::Client;
use monotelemetry_scopedb::scopedb_client::Table;
use monotelemetry_test::Recorder;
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
    let emitter = Emitter::builder()
        .sink(MapSink::new(sink.clone(), |mut event| {
            let current = Context::current();
            let span = current.span();
            let context = span.span_context();
            if context.is_valid() && event.context.get("trace_id").is_none() {
                event
                    .context
                    .insert("trace_id", context.trace_id().to_string());
            }
            event
        }))
        .build();
    {
        let _emitter = Scope::bind(emitter.clone());
        let span = SpanContext::new(
            TraceId::from(42_u128),
            SpanId::from(7_u64),
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        let _guard = Context::new().with_remote_span_context(span).attach();
        monotelemetry::event!("comment.posted");
        {
            let _scope = Scope::bind(EventContext::current().with("trace_id", "own"));
            monotelemetry::event!("comment.hidden");
        }
    }
    {
        let _emitter = Scope::bind(emitter);
        monotelemetry::event!("comment.restored");
    }
    sink.shutdown().await;
    let rows = received.try_recv().unwrap();
    assert_eq!(rows.len(), 3);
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
    let memory = Recorder::default();
    let emitter = Emitter::builder()
        .source("service", "comments")
        .source("node", u64::MAX)
        .source("workers", json!({"ids": [0, i64::MAX, u64::MAX]}))
        .sink(sink.clone())
        .sink(memory.clone())
        .build();
    {
        let _emitter = Scope::bind(emitter);
        let _scope = Scope::bind(EventContext::current().with("post_id", "P42"));
        monotelemetry::event!("comment.posted", count = 1, role = "owner");
        let stats = json!({"score": 0.125, "delta": -2, "ids": [7, u64::MAX]});
        monotelemetry::event!("comment.ranked", stats, id = u64::MAX, max = i64::MAX);
    }
    sink.flush().await;
    let rows = received.try_recv().unwrap();
    assert_eq!(rows.len(), 2);
    let originals = memory.take();
    assert_eq!(rows[0]["source"]["node"], u64::MAX.to_string());
    assert_eq!(
        rows[0]["source"]["workers"]["ids"],
        json!([0, i64::MAX, u64::MAX.to_string()])
    );
    assert_eq!(rows[1]["source"]["node"], u64::MAX.to_string());
    assert_eq!(
        originals[0].source.get("node").unwrap().as_u64(),
        Some(u64::MAX)
    );
    assert_eq!(
        originals[0].source.get("workers").unwrap()["ids"][2],
        u64::MAX
    );
    assert_eq!(rows[0]["body"], json!({"count": 1, "role": "owner"}));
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
    assert_eq!(originals[1].body.get("stats").unwrap()["ids"][1], u64::MAX);
    sink.shutdown().await;
    assert!(received.try_recv().is_err());
}

#[tokio::test]
async fn creates_only_a_missing_table_at_the_previewed_catalog_version() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut requests) = mpsc::unbounded_channel();
    let created = Arc::new(AtomicBool::new(false));
    let app = Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let tx = tx.clone();
            let created = created.clone();
            async move {
                let path = uri.path();
                let mut definition: Value =
                    serde_json::from_str(include_str!("../catalog.json")).unwrap();
                let racing = path.ends_with("/racing");
                definition["name"] = path.rsplit('/').next().unwrap().into();
                let plan = json!({"before":null,"after":definition,"destructive":false});
                let write = method == Method::PUT && uri.query().is_none();
                let response = if path.ends_with("/other404") {
                    (StatusCode::NOT_FOUND, json!({"error":{"code":"route_missing","message":"missing"}}))
                } else if write && path.ends_with("/other412") {
                    (StatusCode::PRECONDITION_FAILED, json!({"error":{"code":"proxy_error","message":"unknown"}}))
                } else if write && path.ends_with("/unknown") {
                    (StatusCode::PRECONDITION_FAILED, json!({"error":{"code":"precondition_failed"}}))
                } else if racing && write {
                    created.store(true, Ordering::Relaxed);
                    (StatusCode::PRECONDITION_FAILED, json!({"error":{"code":"precondition_failed","message":"concurrent create"}}))
                } else if path.ends_with("/existing") || (racing && created.load(Ordering::Relaxed)) {
                    (
                        StatusCode::OK,
                        json!({"name":"existing","comment":"custom"}),
                    )
                } else if path.ends_with("/denied") {
                    (
                        StatusCode::FORBIDDEN,
                        json!({"error":{"code":"forbidden","message":"private"}}),
                    )
                } else if method == Method::GET {
                    (
                        StatusCode::NOT_FOUND,
                        json!({"error":{"code":"not_found","message":"missing"}}),
                    )
                } else {
                    (StatusCode::OK, plan)
                };
                tx.send((method, uri, headers, body)).unwrap();
                (response.0, [("etag", "\"v4\"")], response.1.to_string())
            }
        },
    );
    tokio::spawn(axum::serve(listener, app).into_future());
    let client = Client::builder(format!("http://{addr}")).build().unwrap();
    let open = |name: &str| {
        ScopeDBSink::builder(client.table(name).with_schema("app"))
            .auto_create_table(true)
            .build()
    };
    for builder in [
        ScopeDBSink::builder(client.table("empty")).max_queue_size(0),
        ScopeDBSink::builder(client.table("oversized")).max_buffered_bytes(usize::MAX),
    ] {
        let invalid = builder.auto_create_table(true).build().await;
        assert!(invalid.is_err_and(|error| error.kind() == std::io::ErrorKind::InvalidInput));
        assert!(requests.try_recv().is_err());
    }
    let sink = open("logs.2026").await.unwrap();
    sink.shutdown().await;
    let (method, uri, _, _) = requests.try_recv().unwrap();
    assert_eq!(method, Method::GET);
    assert!(uri.path().ends_with("/schemas/app/tables/logs.2026"));
    let (method, uri, headers, body) = requests.try_recv().unwrap();
    assert_eq!(method, Method::PUT);
    assert_eq!(uri.query(), Some("dry_run=true"));
    assert!(!headers.contains_key("if-match"));
    let table: CatalogTable = serde_json::from_slice(&body).unwrap();
    assert_eq!(table.name, "logs.2026");
    assert_eq!(
        table.comment.as_deref(),
        Some("One row per MonoTelemetry event")
    );
    let (method, uri, headers, applied) = requests.try_recv().unwrap();
    assert_eq!(method, Method::PUT);
    assert_eq!(uri.query(), None);
    assert_eq!(headers["if-match"], "\"v4\"");
    assert_eq!(applied, body);
    open("existing").await.unwrap().shutdown().await;
    assert_eq!(requests.try_recv().unwrap().0, Method::GET);
    assert!(
        open("denied")
            .await
            .is_err_and(|error| !error.to_string().contains("private"))
    );
    assert_eq!(requests.try_recv().unwrap().0, Method::GET);
    assert!(open("other404").await.is_err());
    assert_eq!(requests.try_recv().unwrap().0, Method::GET);
    assert!(requests.try_recv().is_err());
    for name in ["unknown", "other412"] {
        assert!(open(name).await.is_err());
        let calls: Vec<_> = iter::from_fn(|| requests.try_recv().ok())
            .map(|r| r.0)
            .collect();
        assert_eq!(calls, [Method::GET, Method::PUT, Method::PUT], "{name}");
    }
    open("racing").await.unwrap().shutdown().await;
    let remaining: Vec<_> = iter::from_fn(|| requests.try_recv().ok())
        .map(|r| r.0)
        .collect();
    assert_eq!(
        remaining,
        [Method::GET, Method::PUT, Method::PUT, Method::GET]
    );
}

#[tokio::test]
async fn reports_a_missing_table_without_creating_it() {
    if std::env::var_os("MTEL_DIAGNOSTIC_CHILD").is_none() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "reports_a_missing_table_without_creating_it"])
            .env("MTEL_DIAGNOSTIC_CHILD", "1")
            .output()
            .unwrap();
        assert!(child.status.success());
        let text = String::from_utf8(child.stderr).unwrap();
        assert!(text.contains("HTTP 404"));
        return;
    }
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
    sink.shutdown().await;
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
    sink.flush().await;
    monotelemetry::event!(emitter, "unknown");
    sink.flush().await;
    monotelemetry::event!(emitter, "ok");
    sink.shutdown().await;
    sink.clone().shutdown().await;
    for name in ["refused", "unknown", "ok"] {
        assert_eq!(received.try_recv().unwrap()[0]["name"], name);
    }
    assert!(received.try_recv().is_err());
    monotelemetry::event!(emitter, "too.late");
    assert!(received.try_recv().is_err());
}

#[tokio::test]
async fn bounds_pending_bytes_and_finishes_after_a_cancelled_shutdown() {
    let (table, mut received) = receiver().await;
    let sink = ScopeDBSink::builder(table)
        .max_buffered_bytes(8 * 1024 * 1024)
        .build()
        .await
        .unwrap();
    let emitter = Emitter::builder().sink(sink.clone()).build();
    {
        let _emitter = Scope::bind(emitter);
        monotelemetry::event!("timeout", data = "x".repeat(4 * 1024 * 1024));
        monotelemetry::event!("overflow", data = "x".repeat(4 * 1024 * 1024));
        monotelemetry::event!("too.large", data = "x".repeat(8 * 1024 * 1024));
    }
    let wait = tokio::time::timeout(Duration::from_millis(10), sink.shutdown()).await;
    assert!(wait.is_err());
    sink.shutdown().await;
    assert_eq!(received.try_recv().unwrap()[0]["name"], "timeout");
    assert!(received.try_recv().is_err());
}

#[tokio::test]
async fn a_pending_request_uses_the_last_row_slot_until_it_finishes() {
    let (table, mut received) = receiver().await;
    let sink = ScopeDBSink::builder(table)
        .max_queue_size(1)
        .build()
        .await
        .unwrap();
    let emitter = Emitter::builder().sink(sink.clone()).build();
    monotelemetry::event!(emitter, "timeout");
    let rows = tokio::time::timeout(Duration::from_secs(3), received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rows[0]["name"], "timeout");
    monotelemetry::event!(emitter, "overflow");
    sink.flush().await;
    monotelemetry::event!(emitter, "after");
    sink.shutdown().await;
    assert_eq!(received.try_recv().unwrap()[0]["name"], "after");
    assert!(received.try_recv().is_err());
}

#[tokio::test]
async fn a_full_stream_keeps_queued_events_and_drops_the_newest() {
    let (table, mut received) = receiver().await;
    let sink = ScopeDBSink::builder(table)
        .max_queue_size(2048)
        .build()
        .await
        .unwrap();
    let emitter = Emitter::builder().sink(sink.clone()).build();
    {
        let _emitter = Scope::bind(emitter);
        for index in 0_u64..4096 {
            monotelemetry::event!("queued", index);
        }
    }
    sink.shutdown().await;
    let mut indices = Vec::new();
    while let Ok(batch) = received.try_recv() {
        assert!(batch.len() <= 256);
        for row in batch {
            indices.push(row["body"]["index"].as_u64().unwrap());
        }
    }
    indices.sort_unstable();
    let committed = indices.len() as u64;
    assert!((2048..4096).contains(&committed));
    assert!(indices[..2048].iter().copied().eq(0..2048));
    assert!(indices.windows(2).all(|pair| pair[0] < pair[1]));
}
