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

use monotelemetry_batch::Batch;
pub use monotelemetry_batch::QueueConfig;
use monotelemetry_batch::write_error;
use monotelemetry_core::Body;
use monotelemetry_core::Context;
use monotelemetry_core::Drain;
use monotelemetry_core::Event;
use monotelemetry_core::Sink;
use monotelemetry_core::Source;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

use crate::sql_api::SqlApi;

mod sql_api;

/// Account, credentials and destination for [`SnowflakeSink`].
///
/// ```rust
/// use monotelemetry_snowflake::SnowflakeConfig;
///
/// fn destination(token: &str) -> SnowflakeConfig<'_> {
///     SnowflakeConfig {
///         endpoint: "https://org-account.snowflakecomputing.com",
///         token,
///         warehouse: "INGEST",
///         database: "OBSERVABILITY",
///         schema: "PUBLIC",
///         table: "EVENTS",
///     }
/// }
/// ```
pub struct SnowflakeConfig<'a> {
    /// Account HTTPS origin, without an API path.
    pub endpoint: &'a str,
    /// Raw bearer token without the `Bearer` prefix.
    pub token: &'a str,
    /// Warehouse that executes the inserts.
    pub warehouse: &'a str,
    /// Database containing the target schema.
    pub database: &'a str,
    /// Schema containing the event table.
    pub schema: &'a str,
    /// Existing event table name as a Snowflake identifier.
    pub table: &'a str,
}

/// Inserts event batches using the Snowflake SQL API. Clones share one writer. Delivery failures
/// are reported on standard error.
///
/// ```rust
/// use monotelemetry_snowflake::SnowflakeSink;
///
/// async fn record(output: SnowflakeSink) {
///     let app = monotelemetry::Emitter::builder().sink(output).build();
///     monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
///     app.shutdown().await;
/// }
/// ```
#[derive(Clone)]
pub struct SnowflakeSink {
    batch: Batch,
}

#[derive(Serialize)]
struct Row<'a> {
    time: i128,
    name: &'a str,
    body: &'a Body,
    source: &'a Source,
    context: &'a Context,
}

impl SnowflakeSink {
    /// Validates the endpoint and token format at setup. The first write contacts Snowflake. See the [table setup](https://monotelemetry.io/docs/snowflake).
    ///
    /// ```rust
    /// use monotelemetry_snowflake::SnowflakeConfig;
    /// use monotelemetry_snowflake::SnowflakeSink;
    ///
    /// fn output(config: SnowflakeConfig<'_>) -> std::io::Result<SnowflakeSink> {
    ///     SnowflakeSink::new(config)
    /// }
    /// ```
    pub fn new(config: SnowflakeConfig<'_>) -> io::Result<Self> {
        Self::with_queue(config, QueueConfig::default())
    }

    /// Sets explicit event and byte limits. Use positive values. Events that exceed the available
    /// capacity are dropped with a diagnostic.
    ///
    /// ```rust
    /// use monotelemetry_snowflake::QueueConfig;
    /// use monotelemetry_snowflake::SnowflakeConfig;
    /// use monotelemetry_snowflake::SnowflakeSink;
    ///
    /// fn output(config: SnowflakeConfig<'_>) -> std::io::Result<SnowflakeSink> {
    ///     let limits = QueueConfig {
    ///         max_queue_size: 1024,
    ///         ..QueueConfig::default()
    ///     };
    ///     SnowflakeSink::with_queue(config, limits)
    /// }
    /// ```
    pub fn with_queue(config: SnowflakeConfig<'_>, queue: QueueConfig) -> io::Result<Self> {
        let api = SqlApi::new(config.endpoint, config.token)?;
        let insert = json!({
            "statement": "INSERT INTO IDENTIFIER(?) (time, name, body, source, context)
                SELECT TO_TIMESTAMP_NTZ(value:time::NUMBER, 9), value:name::STRING,
                       value:body, value:source, value:context
                FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?)))",
            "warehouse": config.warehouse,
            "database": config.database,
            "schema": config.schema,
            "bindings": {
                "1": { "type": "TEXT", "value": config.table },
                "2": { "type": "TEXT" }
            }
        });
        let batch = Batch::with_queue("SnowflakeSink", queue, move |events| {
            let mut rows = Vec::with_capacity(events.len());
            for event in events {
                rows.push(Row {
                    time: event.time.as_nanosecond(),
                    name: &event.name,
                    body: &event.body,
                    source: &event.source,
                    context: &event.context,
                });
            }
            let mut request = insert.clone();
            request["bindings"]["2"]["value"] = Value::String(serde_json::to_string(&rows)?);
            let result = api.execute(request)?;
            if let Some(count) = result["stats"].get("numRowsInserted") {
                let count = match count {
                    Value::String(value) => value.parse().ok(),
                    _ => count.as_u64(),
                };
                if count != Some(events.len() as u64) {
                    return Err(write_error("unexpected Snowflake insert count"));
                }
            }
            Ok(())
        })?;
        Ok(Self { batch })
    }

    /// Waits for earlier write attempts and keeps the sink open. A completed flush does not confirm
    /// delivery.
    ///
    /// ```rust
    /// async fn checkpoint(output: &monotelemetry_snowflake::SnowflakeSink) {
    ///     output.flush().await;
    /// }
    /// ```
    pub async fn flush(&self) {
        self.batch.flush().await
    }

    /// Stops accepting events through any clone and waits for pending writes. A separate flush is
    /// unnecessary.
    ///
    /// ```rust
    /// async fn finish(output: &monotelemetry_snowflake::SnowflakeSink) {
    ///     output.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        self.batch.shutdown().await
    }
}

impl Sink for SnowflakeSink {
    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.batch.drain(drain);
    }

    fn emit(&self, event: Event) {
        self.batch.emit(event);
    }
}
