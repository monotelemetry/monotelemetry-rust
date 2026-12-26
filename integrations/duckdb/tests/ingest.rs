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
use monotelemetry::Fields;
use monotelemetry::NameFilterSink;
use monotelemetry::OwnedEvent;
use monotelemetry::Sink;
use monotelemetry::Value;
use monotelemetry_duckdb::DuckDBSink;
use monotelemetry_duckdb::duckdb::Connection;
use serde_json::json;

const SCHEMA: &str = include_str!("../schema.sql");

#[tokio::test]
async fn preserves_typed_events_and_supports_field_queries() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let sink = DuckDBSink::new(db.try_clone().unwrap(), "main.events").unwrap();
    let stats = json!({
        "score": 0.125,
        "delta": i64::MIN,
        "items": [u64::MAX, null, true, {"text": "O'Brien 的评论"}]
    });
    let event = Event {
        time: "2026-03-12T09:30:00.123456789Z".parse().unwrap(),
        name: "comment.posted",
        source: Fields(&[
            ("service", "comments".into()),
            ("version", "1.0".into()),
            ("node", Value::serde(&stats)),
        ]),
        context: &Context::default()
            .with("user_id", "U1")
            .with("post_id", "P42"),
        body: Fields(&[("mentions", Value::Int(2)), ("stats", Value::serde(&stats))]),
    };
    sink.emit(&event);
    sink.flush().await.unwrap();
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
        serde_json::from_str::<OwnedEvent>(&stored).unwrap(),
        event.to_owned()
    );
    let mentions: i64 = db
        .query_row(
            "SELECT sum(body.mentions) FROM events
             WHERE source.service = 'comments' AND source.version IN ('1.0', '1.1')
               AND context.post_id = 'P42' AND time >= TIMESTAMP '2026-03-12 09:30:00'
             GROUP BY date_trunc('minute', time)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(mentions, 2);
    sink.shutdown().await.unwrap();
    assert_eq!(sink.dropped(), 0);
    sink.emit(&event);
    assert_eq!(sink.dropped(), 1);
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
        let _emitter = emitter.bind();
        monotelemetry::event!("first");
        monotelemetry::event!("duplicate");
        monotelemetry::event!("duplicate");
    }
    assert!(sink.flush().await.is_err());
    monotelemetry::event!(emitter, "last");
    sink.shutdown().await.unwrap();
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
    assert!(sink.shutdown().await.is_err());
    db.execute_batch(SCHEMA).unwrap();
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
    db.execute_batch(SCHEMA).unwrap();
    let sink = DuckDBSink::new(db.try_clone().unwrap(), "events").unwrap();
    let calls = AtomicUsize::new(0);
    let app = Emitter::builder()
        .sink(NameFilterSink::new(sink, move |_| {
            calls.fetch_add(1, Ordering::Relaxed).is_multiple_of(2)
        }))
        .build();
    for n in 1..=3 {
        monotelemetry::event!(app, "file.saved", n);
    }
    app.blocking_flush().unwrap();
    for n in 4..=6 {
        monotelemetry::event!(app, "file.saved", n);
    }
    app.blocking_shutdown().unwrap();
    let values: String = db
        .query_row(
            "SELECT string_agg(body.n::VARCHAR, ',' ORDER BY body.n) FROM events",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(values, "1,3,5");
}
