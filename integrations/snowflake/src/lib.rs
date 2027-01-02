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

use monotelemetry::Context;
use monotelemetry::Event;
use monotelemetry::Sink;
use monotelemetry::event::Body;
use monotelemetry::event::Source;
use monotelemetry_batch::Batch;
pub use monotelemetry_batch::QueueConfig;
pub use monotelemetry_batch::SinkBuilder;
use monotelemetry_batch::write_error;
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
    /// Event table name as a Snowflake identifier.
    pub table: &'a str,
}

/// Inserts event batches using the Snowflake SQL API. Clones share one writer. Delivery failures
/// are reported on standard error.
///
/// ```rust
/// use monotelemetry_snowflake::SnowflakeSink;
///
/// async fn record(output: SnowflakeSink) {
///     let app = monotelemetry::Emitter::builder()
///         .sink(output.clone())
///         .build();
///     monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
///     output.shutdown().await;
/// }
/// ```
#[derive(Clone)]
pub struct SnowflakeSink {
    batch: Batch,
}

#[derive(Serialize)]
struct Row<'a> {
    time: i64,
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
        let (api, insert) = Self::prepare(config)?;
        Self::start(api, insert, QueueConfig::default(), false)
    }

    /// Configures queue limits and optional table creation.
    ///
    /// ```rust
    /// use monotelemetry_snowflake::QueueConfig;
    /// use monotelemetry_snowflake::SnowflakeConfig;
    /// use monotelemetry_snowflake::SnowflakeSink;
    ///
    /// async fn output(config: SnowflakeConfig<'_>) -> std::io::Result<SnowflakeSink> {
    ///     let limits = QueueConfig {
    ///         max_queue_size: 1024,
    ///         ..QueueConfig::default()
    ///     };
    ///     SnowflakeSink::builder(config)
    ///         .queue(limits)
    ///         .auto_create_table(true)
    ///         .build()
    ///         .await
    /// }
    /// ```
    pub fn builder(config: SnowflakeConfig<'_>) -> SinkBuilder<Self> {
        let prepared = Self::prepare(config);
        SinkBuilder::new(move |queue, create| {
            let (api, insert) = prepared?;
            Self::start(api, insert, queue, create)
        })
    }

    fn prepare(config: SnowflakeConfig<'_>) -> io::Result<(SqlApi, Value)> {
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
        Ok((api, insert))
    }

    fn start(api: SqlApi, insert: Value, queue: QueueConfig, create: bool) -> io::Result<Self> {
        if create {
            let ddl = include_str!("../schema.sql").replacen(
                "CREATE TABLE events",
                "CREATE TABLE IF NOT EXISTS IDENTIFIER(?)",
                1,
            );
            let mut request = insert.clone();
            request["statement"] = ddl.into();
            request["bindings"] = json!({"1": insert["bindings"]["1"]});
            api.execute(request)?;
        }
        let batch = Batch::with_queue("SnowflakeSink", queue, move |events| {
            let mut rows = Vec::with_capacity(events.len());
            for event in events {
                rows.push(Row {
                    time: event.time,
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

    /// Waits for pending writes and keeps the sink open.
    ///
    /// ```rust
    /// # use monotelemetry_snowflake::SnowflakeSink;
    /// async fn checkpoint(sink: &SnowflakeSink) {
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
    /// # use monotelemetry_snowflake::SnowflakeSink;
    /// async fn finish(sink: &SnowflakeSink) {
    ///     sink.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        self.batch.shutdown().await;
    }
}

impl Sink for SnowflakeSink {
    fn emit(&self, event: Event) {
        self.batch.emit(event);
    }
}
