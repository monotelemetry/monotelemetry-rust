use std::env;
use std::time::Duration;

use monotelemetry::Emitter;
use monotelemetry::MemorySink;
use monotelemetry::OwnedEvent;
use monotelemetry::Timestamp;
use monotelemetry_clickhouse::ClickHouseSink;
use monotelemetry_clickhouse::clickhouse::Client;
use serde_json::json;

#[tokio::test]
#[ignore]
async fn round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::default()
        .with_url(env::var("CLICKHOUSE_URL")?)
        .with_user(env::var("CLICKHOUSE_USER")?)
        .with_password(env::var("CLICKHOUSE_PASSWORD")?);
    let sink = ClickHouseSink::new(client.clone(), "events")?;
    let memory = MemorySink::new();
    let run_id = Timestamp::now().as_nanosecond().to_string();
    let scope = Emitter::builder()
        .source("service", "comments")
        .source("version", "1.2.3")
        .sink(memory.clone())
        .sink(sink.clone())
        .build()
        .scope()
        .with("run_id", &run_id)
        .with("user_id", "U7");
    scope.run(|| {
        let stats = json!({
            "empty": {}, "items": [{"a": 1}, {"b": 2}], "mixed": [0.125, 9007199254740993_u64],
            "delta": -2, "score": 0.125, "flags": [true, false], "missing": null,
            "trace.id": "literal", "trace": {"id": "nested"}
        });
        monotelemetry::event!(
            "comment.posted",
            mentions = 2,
            tags = ["a", "中文"],
            stats,
            ids = [u64::MAX, 7],
            mixed = [false, "true", 1],
            day = "2026-09-10",
            code = "007",
            missing = None::<u32>
        );
    });
    sink.flush().await?;
    let query = client
        .query(
            "SELECT sum(JSONExtractUInt(body, 'mentions')), any(JSONExtractString(body, 'day')) FROM events
             WHERE name = 'comment.posted' AND context['run_id'] = ?",
        )
        .bind(&run_id);
    let (mentions, day) =
        tokio::time::timeout(Duration::from_secs(3), query.fetch_one::<(u64, String)>()).await??;
    assert_eq!(mentions, 2);
    assert_eq!(day, "2026-09-10");
    scope.run(|| monotelemetry::event!("notification.sent", recipient_id = "U8"));
    sink.shutdown().await?;
    let bytes = client
        .query(
            "SELECT time, name, source, context, body FROM events
             WHERE context['run_id'] = ? AND source['service'] = 'comments'
             ORDER BY name",
        )
        .bind(&run_id)
        .with_setting("date_time_output_format", "iso")
        .with_setting("output_format_json_quote_64bit_integers", "0")
        .fetch_bytes("JSONEachRow")?
        .collect()
        .await?;
    let mut rows = Vec::new();
    for row in serde_json::Deserializer::from_slice(&bytes).into_iter::<serde_json::Value>() {
        let mut row = row?;
        row["body"] = serde_json::from_str(row["body"].as_str().unwrap())?;
        rows.push(serde_json::from_value::<OwnedEvent>(row)?);
    }
    assert_eq!(rows.len(), 2);
    assert_eq!(rows, memory.take());
    Ok(())
}
