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

#![deny(missing_docs)]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

use std::io;
use std::time::Duration;

use monotelemetry::Event;
use monotelemetry::Sink;
use monotelemetry::sink::warn;
use monotelemetry_batch::Batch;
pub use monotelemetry_batch::QueueConfig;
use monotelemetry_batch::write_error;
use serde::Deserialize;
use serde::Serialize;
use tokio::runtime::Builder;
use ureq::Agent;
use ureq::http::HeaderValue;

/// Queues rows for BigQuery streaming inserts using Application Default Credentials. Clones share
/// one writer. Delivery failures are reported on standard error.
///
/// ```rust
/// use monotelemetry_bigquery::BigQuerySink;
///
/// async fn record(output: BigQuerySink) {
///     let app = monotelemetry::Emitter::builder()
///         .sink(output.clone())
///         .build();
///     monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
///     output.shutdown().await;
/// }
/// ```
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
    /// Accepts a three-part `project.dataset.table` name. Invalid names fail at setup. Authentication occurs on the first write. See the [table setup](https://monotelemetry.io/docs/bigquery).
    ///
    /// ```rust
    /// use monotelemetry_bigquery::BigQuerySink;
    ///
    /// fn output(table: &str) -> std::io::Result<BigQuerySink> {
    ///     BigQuerySink::new(table)
    /// }
    /// ```
    pub fn new(table: &str) -> io::Result<Self> {
        Self::with_queue(table, QueueConfig::default())
    }

    /// Sets explicit event and byte limits. Use positive values. Events that exceed the available
    /// capacity are dropped with a diagnostic.
    ///
    /// ```rust
    /// use monotelemetry_bigquery::BigQuerySink;
    /// use monotelemetry_bigquery::QueueConfig;
    ///
    /// fn output(table: &str) -> std::io::Result<BigQuerySink> {
    ///     let limits = QueueConfig {
    ///         max_queue_size: 1024,
    ///         ..QueueConfig::default()
    ///     };
    ///     BigQuerySink::with_queue(table, limits)
    /// }
    /// ```
    pub fn with_queue(table: &str, queue: QueueConfig) -> io::Result<Self> {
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
        let emulator = if cfg!(feature = "emulator") {
            std::env::var_os("MTEL_BIGQUERY_EMULATOR")
        } else {
            None
        };
        let endpoint = match &emulator {
            Some(url) => {
                let Some(port) = url
                    .to_str()
                    .and_then(|url| url.strip_prefix("http://127.0.0.1:"))
                    .and_then(|port| port.parse::<u16>().ok())
                else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "expected http://127.0.0.1:port for the BigQuery emulator",
                    ));
                };
                format!("http://127.0.0.1:{port}")
            }
            None => "https://bigquery.googleapis.com".to_owned(),
        };
        let url = format!(
            "{endpoint}/bigquery/v2/projects/{project}/datasets/{dataset}/tables/{table}/insertAll"
        );
        let agent = Agent::config_builder()
            .max_redirects(0)
            .timeout_global(Some(Duration::from_secs(15)))
            .build()
            .new_agent();
        let mut runtime = None;
        let mut provider = None;
        let mut authenticate = move || -> io::Result<Option<HeaderValue>> {
            if emulator.is_some() {
                return Ok(None);
            }
            let runtime = match &runtime {
                Some(rt) => rt,
                None => runtime.insert(Builder::new_current_thread().enable_all().build()?),
            };
            let token = runtime.block_on(async {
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
            })?;
            let mut auth = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid BigQuery token")
            })?;
            auth.set_sensitive(true);
            Ok(Some(auth))
        };
        let batch = Batch::with_queue("BigQuerySink", queue, move |events| {
            let mut payload = Vec::new();
            for event in events {
                let row = serde_json::to_vec(&Row {
                    json: Fields {
                        time: format!(
                            "{:.6}",
                            jiff::Timestamp::from_nanosecond(i128::from(event.time))
                                .expect("i64 nanoseconds fit in a timestamp")
                        ),
                        name: &event.name,
                        body: serde_json::to_string(&event.body)?,
                        source: serde_json::to_string(&event.source)?,
                        context: serde_json::to_string(&event.context)?,
                    },
                })?;
                const LIMIT: usize = 9_500_000;
                if row.len() + 11 > LIMIT {
                    warn("BigQuerySink", "dropped an oversized event (row limit)", "");
                    continue;
                }
                if payload.len() + row.len() + 3 > LIMIT {
                    send(&agent, &url, authenticate()?.as_ref(), &mut payload)?;
                    payload.clear();
                }
                if payload.is_empty() {
                    payload.extend_from_slice(br#"{"rows":["#);
                } else {
                    payload.push(b',');
                }
                payload.extend_from_slice(&row);
            }
            if !payload.is_empty() {
                send(&agent, &url, authenticate()?.as_ref(), &mut payload)?;
            }
            Ok(())
        })?;
        Ok(Self { batch })
    }

    /// Waits for pending writes and keeps the sink open.
    ///
    /// ```rust
    /// # use monotelemetry_bigquery::BigQuerySink;
    /// async fn checkpoint(sink: &BigQuerySink) {
    ///     sink.flush().await;
    /// }
    /// ```
    pub async fn flush(&self) {
        self.batch.flush().await;
    }

    /// Finishes pending writes and stops the worker for all clones. Finish producers first.
    /// If the wait is cancelled, call this again to wait for completion.
    ///
    /// ```rust
    /// # use monotelemetry_bigquery::BigQuerySink;
    /// async fn finish(sink: &BigQuerySink) {
    ///     sink.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        self.batch.shutdown().await;
    }
}

fn send(
    agent: &Agent,
    url: &str,
    auth: Option<&HeaderValue>,
    payload: &mut Vec<u8>,
) -> io::Result<()> {
    payload.extend_from_slice(b"]}");
    let mut request = agent.post(url);
    if let Some(auth) = auth {
        request = request.header("authorization", auth);
    }
    let mut response = request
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
    fn emit(&self, event: Event) {
        self.batch.emit(event);
    }
}
