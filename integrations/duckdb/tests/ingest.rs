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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry::event::Body;
use monotelemetry::event::capture;
use monotelemetry::sink::FilterSink;
use monotelemetry_duckdb::DuckDBSink;
use monotelemetry_duckdb::duckdb::Connection;
use serde_json::json;

const SCHEMA: &str = include_str!("../schema.sql");

#[tokio::test]
async fn preserves_typed_events_and_supports_field_queries() {
    let db = Connection::open_in_memory().unwrap();
    let open = || {
        DuckDBSink::builder(db.try_clone().unwrap(), "main.events")
            .auto_create_table(true)
            .build()
    };
    let (sink, other) = tokio::try_join!(open(), open()).unwrap();
    other.shutdown().await;
    let comment: String = db
        .query_row(
            "SELECT comment FROM duckdb_tables() WHERE table_name = 'events'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(comment, "One row per MonoTelemetry event");
    let stats = json!({
        "score": 0.125,
        "delta": i64::MIN,
        "items": [u64::MAX, null, true, {"text": "O'Brien 的评论"}]
    });
    let event = Event {
        time: 1773307800123456789,
        name: "comment.posted",
        source: [
            ("service", "comments".into()),
            ("service_version", "1.0".into()),
            ("node", capture(&stats)),
        ]
        .into_iter()
        .collect(),
        context: Context::default()
            .with("user_id", "U1")
            .with("post_id", "P42"),
        body: Body::from_iter([("mentions", 2.into()), ("stats", capture(&stats))]),
    };
    sink.emit(event.clone());
    sink.flush().await;
    let stored: String = db
        .query_row(
            "SELECT to_json(e) FROM (
                 SELECT strftime(time, '%Y-%m-%dT%H:%M:%S.%nZ') AS time, name, body, source, context
                 FROM events
                 WHERE name = 'comment.posted' AND context.user_id = 'U1'
             ) e",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&stored).unwrap(),
        serde_json::to_value(&event).unwrap()
    );
    let mentions: i64 = db
        .query_row(
            "SELECT sum(body.mentions) FROM events
             WHERE source.service = 'comments' AND source.service_version IN ('1.0', '1.1')
               AND context.post_id = 'P42' AND time >= TIMESTAMP '2026-03-12 09:30:00'
             GROUP BY date_trunc('minute', time)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(mentions, 2);
    sink.shutdown().await;
    sink.emit(event);
    sink.flush().await;
}

#[tokio::test]
async fn rolls_back_the_whole_batch_and_accepts_later_events() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute_batch("CREATE UNIQUE INDEX names ON events (name)")
        .unwrap();
    let sink = DuckDBSink::new(db.try_clone().unwrap(), "events").unwrap();
    let emitter = Emitter::builder().sink(sink.clone()).build();
    {
        let _emitter = Scope::bind(emitter.clone());
        monotelemetry::event!("first");
        monotelemetry::event!("duplicate");
        monotelemetry::event!("duplicate");
    }
    sink.flush().await;
    monotelemetry::event!(emitter, "last");
    sink.shutdown().await;
    let names: String = db
        .query_row("SELECT string_agg(name) FROM events", [], |row| row.get(0))
        .unwrap();
    assert_eq!(names, "last");
}

#[tokio::test]
async fn reports_a_missing_table_without_creating_it() {
    let db = Connection::open_in_memory().unwrap();
    let sink = DuckDBSink::new(db.try_clone().unwrap(), "events").unwrap();
    let emitter = Emitter::builder().sink(sink.clone()).build();
    monotelemetry::event!(emitter, "comment.posted");
    sink.shutdown().await;
    db.execute_batch(SCHEMA).unwrap();
}

#[tokio::test]
async fn leaves_existing_tables_untouched_and_returns_setup_errors() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE custom (i INTEGER); COMMENT ON TABLE custom IS 'mine'; INSERT INTO custom VALUES (42)").unwrap();
    let open = |name| {
        DuckDBSink::builder(db.try_clone().unwrap(), name)
            .auto_create_table(true)
            .build()
    };
    let invalid = DuckDBSink::builder(db.try_clone().unwrap(), "invalid")
        .max_buffered_bytes(0)
        .auto_create_table(true)
        .build()
        .await;
    assert!(invalid.is_err_and(|error| error.kind() == io::ErrorKind::InvalidInput));
    assert!(db.prepare("SELECT * FROM invalid").is_err());
    open("custom").await.unwrap().shutdown().await;
    let row: (i32, String) = db
        .query_row(
            "SELECT i, comment FROM custom, duckdb_tables() WHERE table_name = 'custom'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(row, (42, "mine".into()));
    assert!(open("missing.events").await.is_err());
}

#[test]
fn rejects_invalid_table_names() {
    let db = Connection::open_in_memory().unwrap();
    for table in [
        "",
        "main..events",
        "a.b.c.d",
        "events; DROP TABLE events",
        "events\"",
    ] {
        assert!(matches!(
            DuckDBSink::new(db.try_clone().unwrap(), table),
            Err(error) if error.kind() == io::ErrorKind::InvalidInput
        ));
    }
}

#[test]
fn writes_from_a_synchronous_program() {
    let db = Connection::open_in_memory().unwrap();
    let setup = DuckDBSink::builder(db.try_clone().unwrap(), "events").auto_create_table(true);
    let sink = pollster::block_on(setup.build()).unwrap();
    let calls = AtomicUsize::new(0);
    let app = Emitter::builder()
        .sink(FilterSink::by_event(sink.clone(), move |_| {
            calls.fetch_add(1, Ordering::Relaxed).is_multiple_of(2)
        }))
        .build();
    for n in 1..=3 {
        monotelemetry::event!(app, "file.saved", n);
    }
    pollster::block_on(sink.flush());
    for n in 4..=6 {
        monotelemetry::event!(app, "file.saved", n);
    }
    pollster::block_on(sink.shutdown());
    let values: String = db
        .query_row(
            "SELECT string_agg(body.n::VARCHAR, ',' ORDER BY body.n) FROM events",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(values, "1,3,5");
}
