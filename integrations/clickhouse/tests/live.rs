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

use std::env;
use std::time::Duration;

use jiff::Timestamp;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry_clickhouse::ClickHouseSink;
use monotelemetry_clickhouse::clickhouse::Client;
use monotelemetry_clickhouse::clickhouse::sql::Identifier;
use monotelemetry_test::Recorder;
use serde_json::Value;
use serde_json::json;

#[tokio::test]
#[ignore]
async fn round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::default()
        .with_url(env::var("CLICKHOUSE_URL")?)
        .with_user(env::var("CLICKHOUSE_USER")?)
        .with_password(env::var("CLICKHOUSE_PASSWORD")?);
    let table = format!("events_{}", Timestamp::now().as_nanosecond());
    let open = || {
        ClickHouseSink::builder(client.clone(), &table)
            .auto_create_table(true)
            .build()
    };
    let comment = || {
        client
            .query(
                "SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = ?",
            )
            .bind(&table)
            .fetch_one::<String>()
    };
    open().await?.shutdown().await;
    assert_eq!(comment().await?, "One row per MonoTelemetry event");
    client
        .query("ALTER TABLE ? MODIFY COMMENT 'ours'")
        .bind(Identifier(&table))
        .execute()
        .await?;
    let sink = open().await?;
    assert_eq!(comment().await?, "ours");
    let memory = Recorder::default();
    let run_id = Timestamp::now().as_nanosecond().to_string();
    let emitter = Emitter::builder()
        .source("service", "comments")
        .source("service_version", "1.2.3")
        .source(
            "node",
            json!({"id":3, "primary":true, "tags":["writer","db"]}),
        )
        .sink(memory.clone())
        .sink(sink.clone())
        .build();
    let scope = Scope::current().with(&emitter).with(
        Context::current()
            .with("run_id", &run_id)
            .with("user_id", "U7"),
    );
    {
        let _scope = scope.enter();
        let stats = json!({
            "empty": {}, "items": [{"a": 1}, {"b": 2}], "mixed": [0.125, 42],
            "delta": -2, "score": 0.125, "flags": [true, false], "missing": null,
            "trace.id": "literal", "trace": {"id": "nested"}
        });
        monotelemetry::event!(
            "comment.posted",
            mentions = 2,
            tags = ["a", "中文"],
            stats,
            ids = [u64::MAX, 7],
            mixed = (false, "true", 1),
            day = "2026-09-10",
            code = "007",
            missing = None::<u32>
        );
    }
    sink.flush().await;
    let query = client
        .query(
            "SELECT assumeNotNull(sum(body.mentions.:Int64)), assumeNotNull(any(body.day.:String)) FROM ?
             WHERE name = 'comment.posted' AND context['run_id'] = ?",
        )
        .bind(Identifier(&table))
        .bind(&run_id);
    let (mentions, day) =
        tokio::time::timeout(Duration::from_secs(3), query.fetch_one::<(i64, String)>()).await??;
    assert_eq!(mentions, 2);
    assert_eq!(day, "2026-09-10");
    {
        let _scope = scope.enter();
        monotelemetry::event!("notification.sent", recipient_id = "U8");
    }
    sink.shutdown().await;
    let bytes = client
        .query(
            "SELECT time, name, body, source, context FROM ?
             WHERE context['run_id'] = ? AND source.service.:String = 'comments'
               AND source.node.primary.:Bool AND source.node.id.:Int64 = 3
             ORDER BY name",
        )
        .bind(Identifier(&table))
        .bind(&run_id)
        .with_setting("date_time_output_format", "iso")
        .with_setting("json_type_escape_dots_in_keys", "1")
        .with_setting("output_format_json_quote_64bit_integers", "0")
        .fetch_bytes("JSONEachRow")?
        .collect()
        .await?;
    let mut rows = serde_json::Deserializer::from_slice(&bytes)
        .into_iter::<Value>()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(rows.len(), 2);
    let mut expected = serde_json::to_value(memory.take())?;
    expected[0]["body"]
        .as_object_mut()
        .unwrap()
        .remove("missing");
    let stats = expected[0]["body"]["stats"].as_object_mut().unwrap();
    stats.remove("missing");
    stats.remove("empty");
    for row in &mut rows {
        let time: Timestamp = serde_json::from_value(row["time"].take())?;
        row["time"] = serde_json::to_value(time)?;
    }
    assert_eq!(Value::Array(rows), expected);
    client
        .query("DROP TABLE ? SYNC")
        .bind(Identifier(&table))
        .execute()
        .await?;
    Ok(())
}
