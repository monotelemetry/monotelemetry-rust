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

use jiff::Timestamp;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry_batch::Batch;
use serde_json::Value;
use serde_json::json;
use ureq::http::HeaderValue;

use crate::BigQuerySink;

#[tokio::test]
#[ignore = "writes to MTEL_BIGQUERY_TEST_TABLE using Google application default credentials"]
async fn insert_all_round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let table = std::env::var("MTEL_BIGQUERY_TEST_TABLE")?;
    let project = table.split('.').next().unwrap();
    let provider = gcp_auth::provider().await?;
    let token = provider
        .token(&["https://www.googleapis.com/auth/bigquery"])
        .await?;
    let mut auth = HeaderValue::from_str(&format!("Bearer {}", token.as_str()))?;
    auth.set_sensitive(true);
    let request = ureq::post(format!(
        "https://bigquery.googleapis.com/bigquery/v2/projects/{project}/queries"
    ))
    .header("authorization", auth);
    round_trip(BigQuerySink::new(&table)?, &table, request).await
}

#[tokio::test]
#[ignore = "requires a local BigQuery emulator"]
async fn emulator_round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = std::env::var("MTEL_BIGQUERY_EMULATOR")?;
    let request = ureq::post(format!(
        "{endpoint}/bigquery/v2/projects/mtel-local/queries"
    ));
    let name = format!("events_{}", Timestamp::now().as_nanosecond());
    let table = format!("mtel-local.telemetry.{name}");
    let open = async || -> std::io::Result<BigQuerySink> {
        let endpoint = endpoint.clone();
        let table = table.clone();
        let batch = Batch::with_setup("BigQuerySink", Default::default(), move || {
            BigQuerySink::connect(&table, true, &endpoint, |_| {
                Ok(HeaderValue::from_static("Bearer test"))
            })
        })
        .await?;
        Ok(BigQuerySink { batch })
    };
    open().await?.shutdown().await;
    let url =
        format!("{endpoint}/bigquery/v2/projects/mtel-local/datasets/telemetry/tables/{name}");
    let metadata = || -> Result<Value, Box<dyn std::error::Error>> {
        let mut response = ureq::get(&url).call()?;
        Ok(serde_json::from_reader(response.body_mut().as_reader())?)
    };
    assert_eq!(
        metadata()?["description"],
        "One row per MonoTelemetry event"
    );
    ureq::patch(&url)
        .content_type("application/json")
        .send(r#"{"description":"custom"}"#)?;
    let sink = open().await?;
    assert_eq!(metadata()?["description"], "custom");
    round_trip(sink, &table, request).await
}

async fn round_trip(
    sink: BigQuerySink,
    table: &str,
    request: ureq::RequestBuilder<ureq::typestate::WithBody>,
) -> Result<(), Box<dyn std::error::Error>> {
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
