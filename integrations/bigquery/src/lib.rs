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
use std::thread;
use std::time::Duration;

use monotelemetry::Event;
use monotelemetry::Sink;
use monotelemetry::diagnostic;
use monotelemetry::suppress;
use monotelemetry_batch::Batch;
use monotelemetry_batch::QueueConfig;
use monotelemetry_batch::write_error;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use tokio::runtime::Builder;
use ureq::Agent;
use ureq::http::HeaderValue;

#[cfg(test)]
mod live;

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
        Self::start(table, QueueConfig::default(), false)
    }

    /// Configures queue limits and optional table creation. Table creation requires BigQuery table
    /// creation permission in the dataset.
    ///
    /// ```rust
    /// use monotelemetry_bigquery::BigQuerySink;
    ///
    /// async fn output(table: &str) -> std::io::Result<BigQuerySink> {
    ///     BigQuerySink::builder(table)
    ///         .max_queue_size(1024)
    ///         .max_buffered_bytes(16 * 1024 * 1024)
    ///         .auto_create_table(true)
    ///         .build()
    ///         .await
    /// }
    /// ```
    pub fn builder(table: &str) -> BigQuerySinkBuilder {
        BigQuerySinkBuilder {
            table: table.to_owned(),
            queue: QueueConfig::default(),
            auto_create_table: false,
        }
    }

    fn start(table: &str, queue: QueueConfig, create: bool) -> io::Result<Self> {
        let mut runtime = None;
        let mut provider = None;
        let authenticate = move |scope: &str| {
            let runtime = match &runtime {
                Some(rt) => rt,
                None => runtime.insert(Builder::new_current_thread().enable_all().build()?),
            };
            let result = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(10), async {
                    let provider = match &provider {
                        Some(p) => p,
                        None => provider.insert(gcp_auth::provider().await?),
                    };
                    provider.token(&[scope]).await
                })
                .await
            });
            let token = result
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "BigQuery authentication timed out")
                })?
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "BigQuery authentication failed",
                    )
                })?;
            let mut auth =
                HeaderValue::from_str(&format!("Bearer {}", token.as_str())).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invalid BigQuery token")
                })?;
            auth.set_sensitive(true);
            Ok(auth)
        };
        Self::connect(
            table,
            queue,
            create,
            "https://bigquery.googleapis.com",
            authenticate,
        )
    }

    fn connect(
        table: &str,
        queue: QueueConfig,
        create: bool,
        endpoint: &str,
        mut authenticate: impl FnMut(&str) -> io::Result<HeaderValue> + Send + 'static,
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
        if create {
            let tables =
                format!("{endpoint}/bigquery/v2/projects/{project}/datasets/{dataset}/tables");
            let auth = authenticate("https://www.googleapis.com/auth/bigquery")?;
            let request = agent.post(tables).header("authorization", auth);
            let definition = json!({
                "tableReference": { "projectId": project, "datasetId": dataset, "tableId": table },
                "description": "One row per MonoTelemetry event",
                "schema": { "fields": [
                    {"name": "time", "type": "TIMESTAMP", "mode": "REQUIRED"},
                    {"name": "name", "type": "STRING", "mode": "REQUIRED"},
                    {"name": "body", "type": "JSON", "mode": "REQUIRED"},
                    {"name": "source", "type": "JSON", "mode": "REQUIRED"},
                    {"name": "context", "type": "JSON", "mode": "REQUIRED"}
                ] },
                "timePartitioning": { "type": "DAY", "field": "time" },
                "clustering": { "fields": ["name"] }
            });
            match request
                .content_type("application/json")
                .send(serde_json::to_vec(&definition)?.as_slice())
            {
                Ok(response) if response.status().is_success() => {}
                Err(ureq::Error::StatusCode(409)) => {}
                Err(ureq::Error::StatusCode(status)) => {
                    return Err(io::Error::other(format!(
                        "BigQuery table creation failed (HTTP {status})"
                    )));
                }
                Err(ureq::Error::Timeout(_)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "BigQuery table creation timed out",
                    ));
                }
                _ => return Err(io::Error::other("BigQuery table creation failed")),
            }
        }
        let mut authenticate =
            move || authenticate("https://www.googleapis.com/auth/bigquery.insertdata");
        let batch = Batch::with_queue("BigQuerySink", queue, move |events| {
            let mut payload = Vec::new();
            const REUSE_LIMIT: usize = 64 * 1024;
            let mut row = Vec::with_capacity(128);
            for event in events {
                if row.capacity() > REUSE_LIMIT {
                    row = Vec::with_capacity(128);
                } else {
                    row.clear();
                }
                let json = Fields {
                    time: format!(
                        "{:.6}",
                        jiff::Timestamp::from_nanosecond(i128::from(event.time))
                            .expect("i64 nanoseconds fit in a timestamp")
                    ),
                    name: event.name,
                    body: serde_json::to_string(&event.body)?,
                    source: serde_json::to_string(&event.source)?,
                    context: serde_json::to_string(&event.context)?,
                };
                serde_json::to_writer(&mut row, &Row { json })?;
                const LIMIT: usize = 9_500_000;
                if row.len() + 11 > LIMIT {
                    diagnostic("BigQuerySink", "dropped an oversized event (row limit)", "");
                    continue;
                }
                if payload.len() + row.len() + 3 > LIMIT {
                    send(&agent, &url, authenticate()?, &mut payload)?;
                    payload.clear();
                }
                if payload.is_empty() {
                    payload.extend_from_slice(br#"{"rows":["#);
                } else {
                    payload.push(b',');
                }
                payload.extend_from_slice(&row);
            }
            drop(row);
            if !payload.is_empty() {
                send(&agent, &url, authenticate()?, &mut payload)?;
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

fn send(agent: &Agent, url: &str, auth: HeaderValue, payload: &mut Vec<u8>) -> io::Result<()> {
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

/// Configures a [`BigQuerySink`] through [`BigQuerySink::builder`].
///
/// ```rust
/// use monotelemetry_bigquery::BigQuerySinkBuilder;
///
/// fn small_queue(builder: BigQuerySinkBuilder) -> BigQuerySinkBuilder {
///     builder.max_queue_size(256).max_buffered_bytes(1024 * 1024)
/// }
/// ```
pub struct BigQuerySinkBuilder {
    table: String,
    queue: QueueConfig,
    auto_create_table: bool,
}

impl BigQuerySinkBuilder {
    /// Limits events waiting or being written. Defaults to 8,192.
    ///
    /// ```rust
    /// # use monotelemetry_bigquery::BigQuerySinkBuilder;
    /// # fn configure(builder: BigQuerySinkBuilder) {
    /// let builder = builder.max_queue_size(1024);
    /// # }
    /// ```
    pub fn max_queue_size(mut self, limit: usize) -> Self {
        self.queue.max_queue_size = limit;
        self
    }

    /// Sets the byte budget for buffered events. Defaults to 16 MiB.
    ///
    /// ```rust
    /// # use monotelemetry_bigquery::BigQuerySinkBuilder;
    /// # fn configure(builder: BigQuerySinkBuilder) {
    /// let builder = builder.max_buffered_bytes(8 * 1024 * 1024);
    /// # }
    /// ```
    pub fn max_buffered_bytes(mut self, limit: usize) -> Self {
        self.queue.max_buffered_bytes = limit;
        self
    }

    /// Creates a missing table during setup and leaves existing tables unchanged. Defaults to
    /// `false`.
    ///
    /// ```rust
    /// # use monotelemetry_bigquery::BigQuerySinkBuilder;
    /// # fn configure(builder: BigQuerySinkBuilder) {
    /// let builder = builder.auto_create_table(true);
    /// # }
    /// ```
    pub fn auto_create_table(mut self, enabled: bool) -> Self {
        self.auto_create_table = enabled;
        self
    }

    /// Opens the sink. Zero queue limits and table setup failures return an error.
    ///
    /// ```rust
    /// # use monotelemetry_bigquery::{BigQuerySink, BigQuerySinkBuilder};
    /// # async fn open(builder: BigQuerySinkBuilder) -> std::io::Result<BigQuerySink> {
    /// builder.build().await
    /// # }
    /// ```
    pub async fn build(self) -> io::Result<BigQuerySink> {
        if self.queue.max_queue_size == 0 || self.queue.max_buffered_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "queue limits must be positive",
            ));
        }
        let start = move || BigQuerySink::start(&self.table, self.queue, self.auto_create_table);
        if !self.auto_create_table {
            return start();
        }
        let (send, receive) = flume::bounded(1);
        thread::Builder::new()
            .name("BigQuerySink-setup".into())
            .spawn(move || {
                let _ = send.send(suppress(start));
            })?;
        receive.recv_async().await.map_err(io::Error::other)?
    }
}

impl Sink for BigQuerySink {
    fn emit(&self, event: Event) {
        self.batch.emit(event);
    }
}
