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

use std::collections::HashMap;
use std::io;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::Query;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::http::Uri;
use axum::routing::post;
use monotelemetry::Emitter;
use monotelemetry::MemorySink;
use monotelemetry::OwnedEvent;
use monotelemetry_clickhouse::ClickHouseSink;
use monotelemetry_clickhouse::clickhouse::Client;
use monotelemetry_clickhouse::clickhouse::Compression;
use tokio::net::TcpListener;
use tokio::sync::mpsc;

#[test]
fn rejects_invalid_table_names_before_starting() {
    for table in [
        "",
        "7",
        "db.events",
        "events; DROP TABLE x",
        "events`",
        "a\nb",
    ] {
        let result = ClickHouseSink::new(Client::default(), table);
        assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::InvalidInput));
    }
}

#[tokio::test]
async fn writes_typed_rows_with_credentials_only_in_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut requests) = mpsc::unbounded_channel();
    let app = Router::new().route(
        "/",
        post(
            move |uri: Uri,
                  headers: HeaderMap,
                  Query(params): Query<HashMap<String, String>>,
                  body: Bytes| async move {
                tx.send((uri, headers, params, body)).unwrap();
            },
        ),
    );
    tokio::spawn(axum::serve(listener, app).into_future());
    let client = Client::default()
        .with_url(format!("http://{addr}"))
        .with_database("analytics")
        .with_user("writer")
        .with_password("test-key")
        .with_compression(Compression::None);
    let sink = ClickHouseSink::new(client.clone(), "events_2").unwrap();
    let memory = MemorySink::new();
    let scope = Emitter::builder()
        .source("service", "comments")
        .sink(memory.clone())
        .sink(sink.clone())
        .build()
        .scope()
        .with("user_id", "U7");
    {
        let _scope = scope.enter();
        monotelemetry::event!("comment.posted", mentions = 2, flags = { public: true });
        monotelemetry::event!(
            "comment.ranked",
            ids = [u64::MAX, 7],
            text = "第一行\n\"quoted\""
        );
    }
    sink.flush().await.unwrap();
    let (uri, headers, params, body) = requests.try_recv().unwrap();
    assert_eq!(headers["x-clickhouse-user"], "writer");
    assert_eq!(headers["x-clickhouse-key"], "test-key");
    assert!(!uri.to_string().contains("test-key"));
    assert!(!uri.to_string().contains("writer"));
    assert_eq!(params["database"], "analytics");
    assert_eq!(params["param_table"], "events_2");
    assert_eq!(params["async_insert"], "0");
    assert_eq!(params["json_type_escape_dots_in_keys"], "1");
    assert_eq!(
        params["query"],
        "INSERT INTO {table:Identifier} (time, name, body, source, context) FORMAT JSONEachRow"
    );
    let rows: Vec<OwnedEvent> = std::str::from_utf8(&body)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows, memory.take());
    tokio::time::timeout(Duration::from_secs(3), client.query("SELECT 1").execute())
        .await
        .unwrap()
        .unwrap();
    let (_, _, _, query) = requests.try_recv().unwrap();
    assert_eq!(query, "SELECT 1");
    sink.shutdown().await.unwrap();
    assert!(requests.try_recv().is_err());
    assert_eq!(sink.dropped(), 0);
    {
        let _scope = scope.enter();
        monotelemetry::event!("too.late");
    }
    assert_eq!(sink.dropped(), 1);
}

#[tokio::test]
async fn reports_redacted_failures_without_ddl_or_retries() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut requests) = mpsc::unbounded_channel();
    let app = Router::new().fallback(
        move |Query(params): Query<HashMap<String, String>>, body: Bytes| async move {
            tx.send(params["query"].clone()).unwrap();
            let event: OwnedEvent = serde_json::from_slice(&body).unwrap();
            match event.name.as_str() {
                "missing" => (StatusCode::NOT_FOUND, "Code: 60. unknown table, test-key"),
                "unknown" => (StatusCode::BAD_GATEWAY, "proxy error with test-key"),
                _ => (StatusCode::OK, ""),
            }
        },
    );
    tokio::spawn(axum::serve(listener, app).into_future());
    let client = Client::default()
        .with_url(format!("http://{addr}"))
        .with_password("test-key")
        .with_compression(Compression::None);
    let sink = ClickHouseSink::new(client, "events").unwrap();
    let emitter = Emitter::builder().sink(sink.clone()).build();
    monotelemetry::event!(emitter, "missing");
    let error = sink.flush().await.unwrap_err();
    assert!(error.to_string().contains("60"));
    assert!(!format!("{error:?}").contains("test-key"));
    monotelemetry::event!(emitter, "unknown");
    let error = sink.flush().await.unwrap_err();
    assert!(!format!("{error:?}").contains("test-key"));
    monotelemetry::event!(emitter, "ok");
    sink.shutdown().await.unwrap();
    for _ in 0..3 {
        assert!(requests.try_recv().unwrap().starts_with("INSERT INTO "));
    }
    assert!(requests.try_recv().is_err());
}
