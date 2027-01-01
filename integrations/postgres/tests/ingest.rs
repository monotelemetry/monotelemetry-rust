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

use std::io;

use jiff::Timestamp;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry_postgres::PostgresSink;
use monotelemetry_postgres::sqlx;
use serde_json::Value;
use serde_json::json;
use sqlx::AssertSqlSafe;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use sqlx::types::Json;

#[tokio::test]
async fn validates_table_names_before_connecting() {
    let pool = PgPool::connect_lazy("postgres://localhost/test").unwrap();
    for name in [
        "",
        ".events",
        "app.",
        "app.db.events",
        "1app.events",
        "events;drop",
        &"x".repeat(64),
    ] {
        let result = PostgresSink::new(pool.clone(), name);
        assert!(
            result.is_err_and(|e| e.kind() == io::ErrorKind::InvalidInput),
            "{name}"
        );
    }
    for name in ["events", "app.Events", &"x".repeat(63)] {
        let sink = PostgresSink::new(pool.clone(), name).unwrap();
        Emitter::builder().sink(sink).build().shutdown().await;
    }
    assert_eq!(pool.size(), 0);
}

#[tokio::test]
async fn flush_reports_closed_pool() {
    let pool = PgPool::connect_lazy("postgres://localhost/test").unwrap();
    let sink = PostgresSink::new(pool.clone(), "events").unwrap();
    let emitter = Emitter::builder().sink(sink).build();
    pool.close().await;
    monotelemetry::event!(emitter, "comment.posted");
    emitter.flush().await;
    emitter.shutdown().await;
}

#[tokio::test]
#[ignore]
async fn postgres_round_trip() {
    let url = std::env::var("MTEL_POSTGRES_URL").unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let ddl = include_str!("../schema.sql").replace("CREATE TABLE", "CREATE TEMP TABLE");
    sqlx::raw_sql(AssertSqlSafe(ddl))
        .execute(&pool)
        .await
        .unwrap();
    let sink = PostgresSink::new(pool.clone(), "pg_temp.events").unwrap();
    let emitter = Emitter::builder()
        .source("service", "comments")
        .sink(sink)
        .build();
    let scope = Scope::current()
        .with(&emitter)
        .with(Context::current().with("user_id", "U7"));
    {
        let _scope = scope.enter();
        monotelemetry::event!("comment.posted", data = ("O'Brien 的评论", true, 42));
    }
    emitter.flush().await;
    let Json(event): Json<Value> = sqlx::query_scalar("SELECT to_jsonb(e) FROM pg_temp.events e")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(event["name"], "comment.posted");
    assert_eq!(event["context"]["user_id"], "U7");
    assert_eq!(event["body"]["data"], json!(["O'Brien 的评论", true, 42]));
    let time: Timestamp = event["time"].as_str().unwrap().parse().unwrap();
    assert!(time.as_second() > 0);
    assert_eq!(event["source"]["service"], "comments");
    {
        let _scope = scope.enter();
        for i in 0..300 {
            monotelemetry::event!("comment.indexed", index = i);
        }
    }
    emitter.shutdown().await;
    let count: i64 =
        sqlx::query_scalar("SELECT count(DISTINCT body->>'index') FROM pg_temp.events")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 300);

    let sink = PostgresSink::new(pool.clone(), "pg_temp.events").unwrap();
    let emitter = Emitter::builder().sink(sink).build();
    monotelemetry::event!(emitter, "index.started");
    monotelemetry::event!(emitter, "index.raw", files = ["a\0b"]);
    monotelemetry::event!(emitter, "index.finished", text = r"\u0000");
    emitter.flush().await;
    emitter.shutdown().await;
    let rows: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT name, body->>'text' FROM pg_temp.events WHERE name LIKE 'index.%' ORDER BY name",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        rows,
        [
            ("index.finished".into(), Some(r"\u0000".into())),
            ("index.started".into(), None)
        ]
    );

    sqlx::query("DROP TABLE pg_temp.events")
        .execute(&pool)
        .await
        .unwrap();
    let missing = PostgresSink::new(pool.clone(), "pg_temp.events").unwrap();
    let emitter = Emitter::builder().sink(missing).build();
    monotelemetry::event!(emitter, "missing");
    emitter.shutdown().await;
    pool.close().await;
}
