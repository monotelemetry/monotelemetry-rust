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
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry_clickhouse::ClickHouseSink;
use monotelemetry_clickhouse::clickhouse::Client;
use monotelemetry_clickhouse::clickhouse::Compression;
use monotelemetry_test::Recorder;
use serde_json::Value;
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
    let memory = Recorder::default();
    let emitter = Emitter::builder()
        .source("service", "comments")
        .sink(memory.clone())
        .sink(sink)
        .build();
    let scope = Scope::current()
        .with(&emitter)
        .with(Context::current().with("user_id", "U7"));
    {
        let _scope = scope.enter();
        monotelemetry::event!(
            "comment.posted",
            mentions = 2,
            flags = serde_json::json!({"public":true})
        );
        monotelemetry::event!(
            "comment.ranked",
            ids = [u64::MAX, 7],
            text = "第一行\n\"quoted\""
        );
    }
    emitter.flush().await;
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
    let rows: Vec<Value> = std::str::from_utf8(&body)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        Value::Array(rows),
        serde_json::to_value(memory.take()).unwrap()
    );
    tokio::time::timeout(Duration::from_secs(3), client.query("SELECT 1").execute())
        .await
        .unwrap()
        .unwrap();
    let (_, _, _, query) = requests.try_recv().unwrap();
    assert_eq!(query, "SELECT 1");
    emitter.shutdown().await;
    assert!(requests.try_recv().is_err());
    {
        let _scope = scope.enter();
        monotelemetry::event!("too.late");
    }
    emitter.flush().await;
}

#[tokio::test]
async fn reports_redacted_failures_without_ddl_or_retries() {
    if std::env::var_os("MTEL_DIAGNOSTIC_CHILD").is_none() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "reports_redacted_failures_without_ddl_or_retries",
            ])
            .env("MTEL_DIAGNOSTIC_CHILD", "1")
            .output()
            .unwrap();
        assert!(child.status.success());
        let text = String::from_utf8(child.stderr).unwrap();
        assert!(text.contains("code 60"));
        assert!(!text.contains("test-key"));
        return;
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut requests) = mpsc::unbounded_channel();
    let app = Router::new().fallback(
        move |Query(params): Query<HashMap<String, String>>, body: Bytes| async move {
            tx.send(params["query"].clone()).unwrap();
            let event: Value = serde_json::from_slice(&body).unwrap();
            match event["name"].as_str().unwrap() {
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
    let emitter = Emitter::builder().sink(sink).build();
    monotelemetry::event!(emitter, "missing");
    emitter.flush().await;
    monotelemetry::event!(emitter, "unknown");
    emitter.flush().await;
    monotelemetry::event!(emitter, "ok");
    emitter.shutdown().await;
    for _ in 0..3 {
        assert!(requests.try_recv().unwrap().starts_with("INSERT INTO "));
    }
    assert!(requests.try_recv().is_err());
}
