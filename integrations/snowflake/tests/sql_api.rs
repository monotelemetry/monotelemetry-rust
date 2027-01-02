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

use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::Mutex;

use axum::Router;
use axum::body::Bytes;
use axum::http::HeaderMap;
use axum::http::Method;
use axum::http::StatusCode;
use axum::http::Uri;
use axum::response::IntoResponse;
use axum::response::Redirect;
use axum::response::Response;
use jiff::Timestamp;
use monotelemetry::Context;
use monotelemetry::Event;
use monotelemetry::Sink;
use monotelemetry::event::Body;
use monotelemetry::event::capture;
use monotelemetry_snowflake::SnowflakeConfig;
use monotelemetry_snowflake::SnowflakeSink;
use serde_json::Value as Json;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::mpsc;

const OK: &str = r#"{"code":"090001","sqlState":"00000"}"#;
const HANDLE: &str = "019c06a4-0000-df4f-0000-00100006589e";
const TOKEN: &str = "mock-token";

type Request = (Method, Uri, HeaderMap, Bytes);

async fn server<const N: usize>(
    responses: [Response; N],
) -> (String, mpsc::UnboundedReceiver<Request>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::unbounded_channel();
    let replies = Arc::new(Mutex::new(responses.into_iter()));
    let app = Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            tx.send((method, uri, headers, body)).unwrap();
            let reply = replies
                .lock()
                .unwrap()
                .next()
                .unwrap_or_else(|| StatusCode::BAD_REQUEST.into_response());
            async move { reply }
        },
    );
    tokio::spawn(axum::serve(listener, app).into_future());
    (endpoint, rx)
}

fn config(endpoint: &str) -> SnowflakeConfig<'_> {
    SnowflakeConfig {
        endpoint,
        token: TOKEN,
        warehouse: "IngestWH",
        database: "ANALYTICS",
        schema: "App",
        table: "events",
    }
}

fn event() -> Event {
    Event {
        time: -1,
        name: "comment.posted",
        source: Default::default(),
        context: Context::default(),
        body: Default::default(),
    }
}

#[tokio::test]
async fn creates_the_bound_table_before_writing_and_surfaces_setup_errors() {
    let (endpoint, mut requests) = server([
        OK.into_response(),
        OK.into_response(),
        StatusCode::FORBIDDEN.into_response(),
    ])
    .await;
    let mut destination = config(&endpoint);
    destination.table = r#""events; 'archive'""#;
    let sink = SnowflakeSink::builder(destination)
        .auto_create_table(true)
        .build()
        .await
        .unwrap();
    let (_, _, _, body) = requests.try_recv().unwrap();
    let request: Json = serde_json::from_slice(&body).unwrap();
    let ddl = request["statement"].as_str().unwrap();
    assert!(ddl.starts_with("CREATE TABLE IF NOT EXISTS IDENTIFIER(?)"));
    assert!(ddl.contains("One row per MonoTelemetry event"));
    assert_eq!(
        request["bindings"],
        json!({"1":{"type":"TEXT","value":r#""events; 'archive'""#}})
    );
    sink.emit(event());
    sink.shutdown().await;
    let (_, _, _, body) = requests.try_recv().unwrap();
    let insert: Json = serde_json::from_slice(&body).unwrap();
    assert_eq!(insert["bindings"]["1"], request["bindings"]["1"]);
    assert!(insert["bindings"]["2"]["value"].is_string());
    let result = SnowflakeSink::builder(config(&endpoint))
        .auto_create_table(true)
        .build()
        .await;
    assert!(result.is_err_and(|e| e.to_string().contains("403")));
}

#[tokio::test]
async fn binds_the_table_and_typed_events_in_one_insert() {
    let (endpoint, mut requests) = server([
        r#"{"code":"090001","sqlState":"00000","stats":{"numRowsInserted":2}}"#.into_response(),
    ])
    .await;
    let mut config = config(&endpoint);
    config.table = r#""events; 'archive'""#;
    let sink = SnowflakeSink::new(config).unwrap();
    let nested =
        json!({"ids": [u64::MAX, -17, null], "enabled": true, "ratio": 0.125, "tag": "中文\n'?"});
    let time: Timestamp = "2026-01-02T03:04:05.123456789+08:00".parse().unwrap();
    sink.emit(Event {
        time: time.as_nanosecond().try_into().unwrap(),
        name: "comment.'posted?",
        source: [
            ("service", "comments".into()),
            ("service_version", "v2".into()),
            ("node", capture(&nested)),
        ]
        .into_iter()
        .collect(),
        context: Context::default()
            .with("user_id", "U7")
            .with("post_id", "P42"),
        body: Body::from_iter([("mentions", 3.into()), ("nested", capture(&nested))]),
    });
    sink.clone().emit(event());
    sink.flush().await;
    sink.shutdown().await;
    let (method, uri, headers, body) = requests.try_recv().unwrap();
    assert_eq!(method, Method::POST);
    assert_eq!(uri, "/api/v2/statements");
    assert_eq!(headers["authorization"], format!("Bearer {TOKEN}"));
    assert_eq!(headers["content-type"], "application/json");
    assert_eq!(headers["accept"], "application/json");
    assert_eq!(
        headers["user-agent"],
        concat!("monotelemetry-snowflake/", env!("CARGO_PKG_VERSION"))
    );
    let request: Json = serde_json::from_slice(&body).unwrap();
    assert_eq!(request["warehouse"], "IngestWH");
    assert_eq!(request["database"], "ANALYTICS");
    assert_eq!(request["schema"], "App");
    let sql = request["statement"].as_str().unwrap();
    assert!(sql.starts_with("INSERT INTO IDENTIFIER(?) (time, name, body, source, context)"));
    assert!(sql.contains("TO_TIMESTAMP_NTZ(value:time::NUMBER, 9)"));
    assert!(sql.contains("FLATTEN(INPUT => PARSE_JSON(?))"));
    assert!(!sql.contains("archive"));
    assert!(!sql.contains("posted"));
    assert_eq!(
        request["bindings"]["1"],
        json!({"type":"TEXT","value":r#""events; 'archive'""#})
    );
    assert_eq!(request["bindings"]["2"]["type"], "TEXT");
    let rows: Json =
        serde_json::from_str(request["bindings"]["2"]["value"].as_str().unwrap()).unwrap();
    assert_eq!(
        rows,
        json!([
            {
                "time": time.as_nanosecond(),
                "name": "comment.'posted?",
                "body": {"mentions": 3, "nested": nested},
                "source": {"service": "comments", "service_version": "v2", "node": nested},
                "context": {"user_id": "U7", "post_id": "P42"}
            },
            {"time": -1, "name": "comment.posted", "body": {}, "source": {}, "context": {}}
        ])
    );
    assert!(requests.try_recv().is_err());
    sink.emit(event());
    sink.flush().await;
}

#[tokio::test]
async fn polls_only_the_original_host_and_statement() {
    let (foreign, mut forwarded) = server([OK.into_response()]).await;
    let pending =
        json!({"code": "333334", "statementHandle": HANDLE, "statementStatusUrl": foreign})
            .to_string();
    let (endpoint, mut requests) = server([
        (StatusCode::ACCEPTED, pending.clone()).into_response(),
        (StatusCode::ACCEPTED, pending.clone()).into_response(),
        (StatusCode::TOO_MANY_REQUESTS, pending).into_response(),
        OK.into_response(),
    ])
    .await;
    let sink = SnowflakeSink::new(config(&format!("{endpoint}/"))).unwrap();
    sink.emit(event());
    sink.shutdown().await;
    assert_eq!(requests.try_recv().unwrap().0, Method::POST);
    for _ in 0..3 {
        let (method, uri, headers, body) = requests.try_recv().unwrap();
        assert_eq!(method, Method::GET);
        assert_eq!(uri.to_string(), format!("/api/v2/statements/{HANDLE}"));
        assert_eq!(headers["authorization"], format!("Bearer {TOKEN}"));
        assert!(body.is_empty());
    }
    assert!(requests.try_recv().is_err());
    assert!(forwarded.try_recv().is_err());
}

#[tokio::test]
async fn rejects_redirects_and_mismatched_handles_while_polling() {
    let (foreign, mut forwarded) = server([OK.into_response()]).await;
    let other = "019c06a4-0000-df4f-0000-00100006589f";
    for reply in [
        Redirect::temporary(&foreign).into_response(),
        (StatusCode::ACCEPTED, "{}").into_response(),
        (
            StatusCode::ACCEPTED,
            json!({"code":"333334","statementHandle":other}).to_string(),
        )
            .into_response(),
        json!({"code":"090001","sqlState":"00000","statementHandle":other})
            .to_string()
            .into_response(),
    ] {
        let pending = json!({"code":"333334", "statementHandle":HANDLE}).to_string();
        let (endpoint, mut requests) =
            server([(StatusCode::ACCEPTED, pending).into_response(), reply]).await;
        let sink = SnowflakeSink::new(config(&endpoint)).unwrap();
        sink.emit(event());
        sink.shutdown().await;
        assert_eq!(requests.try_recv().unwrap().0, Method::POST);
        assert_eq!(requests.try_recv().unwrap().0, Method::GET);
        assert!(requests.try_recv().is_err());
    }
    assert!(forwarded.try_recv().is_err());
}

#[tokio::test]
async fn reports_sql_errors_without_replaying_or_exposing_the_response() {
    if std::env::var_os("MTEL_DIAGNOSTIC_CHILD").is_none() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "reports_sql_errors_without_replaying_or_exposing_the_response",
            ])
            .env("MTEL_DIAGNOSTIC_CHILD", "1")
            .output()
            .unwrap();
        assert!(child.status.success());
        let text = String::from_utf8(child.stderr).unwrap();
        assert!(text.contains("422"));
        assert!(text.contains("002003"));
        assert!(!text.contains(TOKEN));
        return;
    }
    let pending = json!({"code":"333334", "statementHandle":HANDLE}).to_string();
    let failed =
        json!({"code":"002003","sqlState":"42S02","message":format!("table missing {TOKEN}")})
            .to_string();
    let (endpoint, mut requests) = server([
        (StatusCode::ACCEPTED, pending).into_response(),
        (StatusCode::UNPROCESSABLE_ENTITY, failed).into_response(),
        OK.into_response(),
    ])
    .await;
    let sink = SnowflakeSink::new(config(&endpoint)).unwrap();
    sink.emit(event());
    sink.flush().await;
    sink.emit(event());
    sink.shutdown().await;
    for method in [Method::POST, Method::GET, Method::POST] {
        assert_eq!(requests.try_recv().unwrap().0, method);
    }
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn rejects_redirects_and_unconfirmed_writes() {
    let (foreign, mut forwarded) = server([OK.into_response()]).await;
    for reply in [
        Redirect::temporary(&foreign).into_response(),
        (
            StatusCode::UNAUTHORIZED,
            json!({"code": TOKEN, "message":format!("invalid {TOKEN}")}).to_string(),
        )
            .into_response(),
        StatusCode::REQUEST_TIMEOUT.into_response(),
        StatusCode::TOO_MANY_REQUESTS.into_response(),
        StatusCode::BAD_GATEWAY.into_response(),
        "bad JSON".into_response(),
        r#"{"code":"000904","sqlState":"42000"}"#.into_response(),
        r#"{"code":"090001","sqlState":"42000"}"#.into_response(),
        r#"{"code":"090001","sqlState":"00000","stats":{"numRowsInserted":0}}"#.into_response(),
        r#"{"code":"090001","sqlState":"00000","stats":{"numRowsInserted":"0"}}"#.into_response(),
        (StatusCode::ACCEPTED, r#"{"statementHandle":"../other"}"#).into_response(),
        (StatusCode::ACCEPTED, "{}").into_response(),
    ] {
        let (endpoint, mut requests) = server([reply]).await;
        let sink = SnowflakeSink::new(config(&endpoint)).unwrap();
        sink.emit(event());
        sink.shutdown().await;
        assert_eq!(requests.try_recv().unwrap().0, Method::POST);
        assert!(requests.try_recv().is_err());
    }
    assert!(forwarded.try_recv().is_err());
}

#[test]
fn rejects_invalid_origins_and_bearer_tokens() {
    for endpoint in [
        "http://account.snowflakecomputing.com",
        "https://user@account.snowflakecomputing.com",
        "https://account.snowflakecomputing.com:bad",
        "https://account.snowflakecomputing.com/path",
        "https://account.snowflakecomputing.com?query",
        "https://account.snowflakecomputing.com#fragment",
    ] {
        let error = SnowflakeSink::new(config(endpoint)).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
    }
    for token in ["", "mock-token\ninvalid", "mock-token bad"] {
        let mut config = config("https://account.snowflakecomputing.com");
        config.token = token;
        let error = SnowflakeSink::new(config).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert!(!format!("{error:?}").contains(TOKEN));
    }
}

#[tokio::test]
async fn rotates_credentials_across_clones_without_exposing_or_replaying_them() {
    let (endpoint, mut requests) = server([
        OK.into_response(),
        StatusCode::UNAUTHORIZED.into_response(),
        OK.into_response(),
    ])
    .await;
    let sink = SnowflakeSink::new(config(&endpoint)).unwrap();
    let other = sink.clone();
    sink.emit(event());
    sink.flush().await;
    assert_eq!(
        requests.try_recv().unwrap().2["authorization"],
        format!("Bearer {TOKEN}")
    );
    other.set_token("replacement").unwrap();
    let error = sink.set_token("invalid secret").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert!(!error.to_string().contains("secret"));
    sink.emit(event());
    sink.flush().await;
    assert_eq!(
        requests.try_recv().unwrap().2["authorization"],
        "Bearer replacement"
    );
    sink.set_token("renewed").unwrap();
    other.emit(event());
    other.shutdown().await;
    assert_eq!(
        requests.try_recv().unwrap().2["authorization"],
        "Bearer renewed"
    );
    assert!(requests.try_recv().is_err());
}
