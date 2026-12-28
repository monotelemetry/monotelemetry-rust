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

pub use duckdb;
use duckdb::Connection;
use monotelemetry_batch::Batch;
pub use monotelemetry_batch::QueueConfig;
use monotelemetry_batch::write_error;
use monotelemetry_core::Drain;
use monotelemetry_core::Event;
use monotelemetry_core::Sink;

/// Writes events to an existing DuckDB table in transactions. Clones share one writer. Delivery
/// failures are reported on standard error.
///
/// ```rust
/// use monotelemetry_duckdb::DuckDBSink;
///
/// async fn record(output: DuckDBSink) {
///     let app = monotelemetry::Emitter::builder().sink(output).build();
///     monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
///     app.shutdown().await;
/// }
/// ```
#[derive(Clone)]
pub struct DuckDBSink {
    batch: Batch,
}

impl DuckDBSink {
    /// Takes ownership of the connection. Pass a table name with up to three dot-separated parts. Invalid names fail at setup. See the [table setup](https://monotelemetry.io/docs/duckdb).
    ///
    /// ```rust
    /// use monotelemetry_duckdb::DuckDBSink;
    /// use monotelemetry_duckdb::duckdb::Connection;
    ///
    /// fn output(connection: Connection) -> std::io::Result<DuckDBSink> {
    ///     DuckDBSink::new(connection, "events")
    /// }
    /// ```
    pub fn new(connection: Connection, table: &str) -> io::Result<Self> {
        Self::with_queue(connection, table, QueueConfig::default())
    }

    /// Sets explicit event and byte limits. Use positive values. Events that exceed the available
    /// capacity are dropped with a diagnostic.
    ///
    /// ```rust
    /// use monotelemetry_duckdb::DuckDBSink;
    /// use monotelemetry_duckdb::QueueConfig;
    /// use monotelemetry_duckdb::duckdb::Connection;
    ///
    /// fn output(connection: Connection) -> std::io::Result<DuckDBSink> {
    ///     let limits = QueueConfig {
    ///         max_queue_size: 1024,
    ///         ..QueueConfig::default()
    ///     };
    ///     DuckDBSink::with_queue(connection, "events", limits)
    /// }
    /// ```
    pub fn with_queue(
        mut connection: Connection,
        table: &str,
        queue: QueueConfig,
    ) -> io::Result<Self> {
        let mut parts = Vec::new();
        for part in table.split('.') {
            if parts.len() == 3
                || part.is_empty()
                || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid DuckDB table name",
                ));
            }
            parts.push(format!("\"{part}\""));
        }
        let table = parts.join(".");
        let insert = format!(
            "INSERT INTO {table} (time, name, body, source, context)
             SELECT (value ->> 'time')::TIMESTAMP_NS, value ->> 'name',
                    value -> 'body', value -> 'source', value -> 'context'
             FROM json_each(?)"
        );
        let batch = Batch::with_queue("DuckDBSink", queue, move |events| {
            let rows = serde_json::to_string(events)?;
            let tx = connection
                .transaction()
                .map_err(|_| write_error("could not begin the transaction"))?;
            tx.execute(&insert, [rows]).map_err(|error| {
                let message = error.to_string();
                let reason =
                    if message.contains("Table with name") && message.contains("does not exist") {
                        "table does not exist"
                    } else {
                        "DuckDB rejected the insert"
                    };
                write_error(reason)
            })?;
            tx.commit()
                .map_err(|_| write_error("could not commit the transaction"))
        })?;
        Ok(Self { batch })
    }

    /// Waits for earlier write attempts and keeps the sink open. A completed flush does not confirm
    /// delivery.
    ///
    /// ```rust
    /// async fn checkpoint(output: &monotelemetry_duckdb::DuckDBSink) {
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
    /// async fn finish(output: &monotelemetry_duckdb::DuckDBSink) {
    ///     output.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        self.batch.shutdown().await
    }
}

impl Sink for DuckDBSink {
    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.batch.drain(drain);
    }

    fn emit(&self, event: Event) {
        self.batch.emit(event);
    }
}
