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

#![forbid(unsafe_code)]

use std::io;
use std::time::Duration;

use monotelemetry_batch::Batch;
pub use monotelemetry_batch::QueueConfig;
use monotelemetry_batch::write_error;
use monotelemetry_core::Drain;
use monotelemetry_core::Event;
use monotelemetry_core::Sink;
use serde::Deserialize;
use serde::Serialize;
use tokio::runtime::Builder;
use ureq::Agent;
use ureq::http::HeaderValue;

#[derive(Clone)]
pub struct BigQuerySink {
    batch: Batch,
}

#[derive(Serialize)]
struct Row<'a> {
    json: Fields<'a>,
}

#[derive(Serialize)]
struct Fields<'a> {
    time: String,
    name: &'a str,
    body: String,
    source: String,
    context: String,
}

#[derive(Deserialize)]
struct Response {
    #[serde(default, rename = "insertErrors")]
    errors: Vec<serde::de::IgnoredAny>,
}

impl BigQuerySink {
    pub fn new(table: &str) -> io::Result<Self> {
        Self::with_queue(table, QueueConfig::default())
    }

    pub fn with_queue(table: &str, queue: QueueConfig) -> io::Result<Self> {
        let mut runtime = None;
        let mut provider = None;
        Self::start("https://bigquery.googleapis.com", table, queue, move || {
            let runtime = match &runtime {
                Some(rt) => rt,
                None => runtime.insert(Builder::new_current_thread().enable_all().build()?),
            };
            runtime.block_on(async {
                let result = tokio::time::timeout(Duration::from_secs(10), async {
                    let provider = match &provider {
                        Some(p) => p,
                        None => provider.insert(gcp_auth::provider().await?),
                    };
                    provider
                        .token(&["https://www.googleapis.com/auth/bigquery.insertdata"])
                        .await
                })
                .await;
                match result {
                    Ok(Ok(token)) => Ok(token.as_str().to_owned()),
                    Ok(Err(_)) => Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "BigQuery authentication failed",
                    )),
                    Err(_) => Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "BigQuery authentication timed out",
                    )),
                }
            })
        })
    }

    fn start(
        endpoint: &str,
        table: &str,
        queue: QueueConfig,
        mut token: impl FnMut() -> io::Result<String> + Send + 'static,
    ) -> io::Result<Self> {
        let mut parts = table.split('.');
        let (Some(project), Some(dataset), Some(table), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected project.dataset.table",
            ));
        };
        if [project, dataset, table].into_iter().any(|part| {
            part.is_empty()
                || !part
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        }) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid BigQuery table name",
            ));
        }
        let url = format!(
            "{endpoint}/bigquery/v2/projects/{project}/datasets/{dataset}/tables/{table}/insertAll"
        );
        let agent = Agent::config_builder()
            .max_redirects(0)
            .timeout_global(Some(Duration::from_secs(15)))
            .build()
            .new_agent();
        let batch = Batch::with_queue("BigQuerySink", queue, move |events| {
            let mut auth =
                HeaderValue::from_str(&format!("Bearer {}", token()?)).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invalid BigQuery token")
                })?;
            auth.set_sensitive(true);
            let mut payload = Vec::new();
            for event in events {
                let row = serde_json::to_vec(&Row {
                    json: Fields {
                        time: format!("{:.6}", event.time),
                        name: event.name,
                        body: serde_json::to_string(&event.body)?,
                        source: serde_json::to_string(&event.source)?,
                        context: serde_json::to_string(&event.context)?,
                    },
                })?;
                const LIMIT: usize = 9_500_000;
                if row.len() + 11 > LIMIT {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "BigQuery row too large",
                    ));
                }
                if payload.len() + row.len() + 3 > LIMIT {
                    send(&agent, &url, &auth, &mut payload)?;
                    payload.clear();
                }
                if payload.is_empty() {
                    payload.extend_from_slice(br#"{"rows":["#);
                } else {
                    payload.push(b',');
                }
                payload.extend_from_slice(&row);
            }
            send(&agent, &url, &auth, &mut payload)
        })?;
        Ok(Self { batch })
    }

    pub async fn flush(&self) {
        self.batch.flush().await
    }

    pub async fn shutdown(&self) {
        self.batch.shutdown().await
    }
}

fn send(agent: &Agent, url: &str, auth: &HeaderValue, payload: &mut Vec<u8>) -> io::Result<()> {
    payload.extend_from_slice(b"]}");
    let mut response = agent
        .post(url)
        .header("authorization", auth)
        .content_type("application/json")
        .send(payload.as_slice())
        .map_err(|error| match error {
            ureq::Error::Timeout(_) => write_error("BigQuery request timed out"),
            _ => write_error("BigQuery request failed"),
        })?;
    if !response.status().is_success() {
        return Err(write_error(format!(
            "BigQuery HTTP status {}",
            response.status()
        )));
    }
    let result: Response = serde_json::from_reader(response.body_mut().as_reader())
        .map_err(|_| write_error("invalid BigQuery response"))?;
    if !result.errors.is_empty() {
        return Err(write_error("BigQuery rejected one or more rows"));
    }
    Ok(())
}

impl Sink for BigQuerySink {
    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.batch.drain(drain);
    }

    fn emit(&self, event: Event) {
        self.batch.emit(event);
    }
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::body::Bytes;
    use axum::http::HeaderMap;
    use axum::routing::post;
    use monotelemetry_core::Emitter;
    use serde_json::Value;
    use serde_json::json;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    use crate::BigQuerySink;

    #[tokio::test]
    async fn insert_all_json_and_partial_failure() {
        assert!(BigQuerySink::new("events").is_err());
        let (tx, mut rx) = mpsc::unbounded_channel();
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", server.local_addr().unwrap());
        let app = Router::new().route(
            "/bigquery/v2/projects/demo-project/datasets/app/tables/events/insertAll",
            post(move |headers: HeaderMap, body: Bytes| {
                let tx = tx.clone();
                async move {
                    assert_eq!(headers["authorization"], "Bearer test");
                    let data: Value = serde_json::from_slice(&body).unwrap();
                    let row = &data["rows"][0]["json"];
                    tx.send(row.clone()).unwrap();
                    if row["name"] == "rejected" {
                        r#"{"insertErrors":[{"index":0}]}"#
                    } else {
                        "{}"
                    }
                }
            }),
        );
        tokio::spawn(async move { axum::serve(server, app).await.unwrap() });
        let sink = BigQuerySink::start(&url, "demo-project.app.events", Default::default(), || {
            Ok("test".into())
        })
        .unwrap();
        let scope = Emitter::builder()
            .sink(sink.clone())
            .build()
            .scope()
            .with("user_id", "U7");
        {
            let _scope = scope.enter();
            monotelemetry::event!("comment.posted", data = ["中文", true, 42]);
        }
        sink.flush().await;
        let row = rx.recv().await.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(row["context"].as_str().unwrap()).unwrap(),
            json!({"user_id":"U7"})
        );
        assert_eq!(
            serde_json::from_str::<Value>(row["body"].as_str().unwrap()).unwrap(),
            json!({"data":["中文",true,42]})
        );
        assert_eq!(row["time"].as_str().unwrap().len(), 27);
        {
            let _scope = scope.enter();
            monotelemetry::event!("rejected");
        }
        sink.shutdown().await;
    }

    #[tokio::test]
    #[ignore]
    async fn emulator() {
        let endpoint = std::env::var("MTEL_BIGQUERY_EMULATOR").unwrap();
        let sink = BigQuerySink::start(
            &endpoint,
            "mtel-local.telemetry.events",
            Default::default(),
            || Ok("test".into()),
        )
        .unwrap();
        let app = Emitter::builder()
            .source("service", "rust")
            .sink(sink.clone())
            .build();
        let key = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        {
            let _scope = app.scope().with("request_id", key).enter();
            monotelemetry::event!("comment.posted", data = ["中文", true, 42]);
        }
        sink.shutdown().await;
        let query = format!(
            "SELECT COUNT(*) FROM telemetry.events
            WHERE time IS NOT NULL AND name = 'comment.posted'
            AND JSON_VALUE(source, '$.service') = 'rust'
            AND JSON_VALUE(context, '$.request_id') = '{key}'
            AND JSON_VALUE(body, '$.data[0]') = '中文'"
        );
        let payload = json!({"query": query, "useLegacySql": false});
        let mut response = ureq::post(format!(
            "{endpoint}/bigquery/v2/projects/mtel-local/queries"
        ))
        .content_type("application/json")
        .send(payload.to_string().as_str())
        .unwrap();
        let result: Value = serde_json::from_reader(response.body_mut().as_reader()).unwrap();
        assert_eq!(result["rows"][0]["f"][0]["v"], "1");
    }
}
