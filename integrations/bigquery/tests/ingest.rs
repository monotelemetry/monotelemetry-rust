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
use monotelemetry_bigquery::BigQuerySink;
use monotelemetry_bigquery::QueueConfig;
use serde_json::Value;
use serde_json::json;

#[test]
fn rejects_invalid_destinations_before_authentication() {
    for table in [
        "events",
        "project.dataset.",
        "project.bad/name.events",
        "a.b.c.d",
    ] {
        assert!(
            matches!(BigQuerySink::new(table), Err(err) if err.kind() == io::ErrorKind::InvalidInput)
        );
    }
    let queue = QueueConfig {
        max_queue_size: 0,
        ..QueueConfig::default()
    };
    assert!(
        matches!(BigQuerySink::with_queue("demo-project.app.events", queue), Err(err) if err.kind() == io::ErrorKind::InvalidInput)
    );
}

#[tokio::test]
async fn authentication_failures_keep_event_data_out_of_diagnostics() {
    let invalid = concat!(env!("CARGO_MANIFEST_DIR"), "/schema.sql");
    if std::env::var("GOOGLE_APPLICATION_CREDENTIALS").as_deref() != Ok(invalid) {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "authentication_failures_keep_event_data_out_of_diagnostics",
            ])
            .env("GOOGLE_APPLICATION_CREDENTIALS", invalid)
            .env_remove("MTEL_BIGQUERY_EMULATOR")
            .output()
            .unwrap();
        assert!(child.status.success());
        let text = String::from_utf8(child.stderr).unwrap();
        assert_eq!(text.matches("BigQuerySink batch write failed").count(), 1);
        assert!(text.contains("permission denied"));
        assert!(!text.contains("schema.sql"));
        assert!(!text.contains("private"));
        return;
    }
    let sink = BigQuerySink::new("demo-project.app.events").unwrap();
    let app = Emitter::builder().sink(sink.clone()).build();
    for _ in 0..2 {
        monotelemetry::event!(app, "private.event", text = "private data");
        sink.flush().await;
    }
    sink.shutdown().await;
}

#[tokio::test]
#[ignore = "writes to MTEL_BIGQUERY_TEST_TABLE using Google application default credentials"]
async fn insert_all_round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let table = std::env::var("MTEL_BIGQUERY_TEST_TABLE")?;
    let project = table.split('.').next().unwrap();
    let provider = gcp_auth::provider().await?;
    let token = provider
        .token(&["https://www.googleapis.com/auth/bigquery"])
        .await?;
    let mut auth = ureq::http::HeaderValue::from_str(&format!("Bearer {}", token.as_str()))?;
    auth.set_sensitive(true);
    let request = ureq::post(format!(
        "https://bigquery.googleapis.com/bigquery/v2/projects/{project}/queries"
    ))
    .header("authorization", auth);
    round_trip(&table, request).await
}

#[cfg(feature = "emulator")]
#[tokio::test]
#[ignore = "requires a local BigQuery emulator"]
async fn emulator_round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = std::env::var("MTEL_BIGQUERY_EMULATOR")?;
    let request = ureq::post(format!(
        "{endpoint}/bigquery/v2/projects/mtel-local/queries"
    ));
    round_trip("mtel-local.telemetry.events", request).await
}

async fn round_trip(
    table: &str,
    request: ureq::RequestBuilder<ureq::typestate::WithBody>,
) -> Result<(), Box<dyn std::error::Error>> {
    let sink = BigQuerySink::new(table)?;
    let app = Emitter::builder()
        .source("service", "rust")
        .sink(sink.clone())
        .build();
    let key = Timestamp::now().as_nanosecond().to_string();
    {
        let _emitter = app.bind();
        let _scope = Context::current().with("request_id", &key).bind();
        monotelemetry::event!("comment.posted", data = ("中文", true, 42));
        monotelemetry::event!("oversized", payload = "x".repeat(10_000_000));
        monotelemetry::event!("comment.indexed", data = ("中文", true, 42));
    }
    sink.shutdown().await;

    let query = format!(
        "SELECT name FROM `{table}`
         WHERE time IS NOT NULL
         AND JSON_VALUE(source, '$.service') = 'rust'
         AND JSON_VALUE(context, '$.request_id') = '{key}'
         AND JSON_VALUE(body, '$.data[0]') = '中文' ORDER BY name"
    );
    let payload = json!({"query": query, "useLegacySql": false});
    let mut response = request
        .content_type("application/json")
        .send(payload.to_string().as_str())?;
    let result: Value = serde_json::from_reader(response.body_mut().as_reader())?;
    assert_eq!(result["rows"][0]["f"][0]["v"], "comment.indexed");
    assert_eq!(result["rows"][1]["f"][0]["v"], "comment.posted");
    Ok(())
}
