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

pub use duckdb;
use duckdb::Connection;
use monotelemetry::Event;
use monotelemetry::Sink;
use monotelemetry_batch::Batch;
pub use monotelemetry_batch::QueueConfig;
pub use monotelemetry_batch::SinkBuilder;
use monotelemetry_batch::write_error;

/// Writes events to a DuckDB table in transactions. Clones share one writer. Delivery
/// failures are reported on standard error.
///
/// ```rust
/// use monotelemetry_duckdb::DuckDBSink;
///
/// async fn record(output: DuckDBSink) {
///     let app = monotelemetry::Emitter::builder()
///         .sink(output.clone())
///         .build();
///     monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
///     output.shutdown().await;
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
        Self::start(connection, table, QueueConfig::default(), false)
    }

    /// Configures queue limits and optional table creation.
    ///
    /// ```rust
    /// use monotelemetry_duckdb::DuckDBSink;
    /// use monotelemetry_duckdb::QueueConfig;
    /// use monotelemetry_duckdb::duckdb::Connection;
    ///
    /// async fn output(connection: Connection) -> std::io::Result<DuckDBSink> {
    ///     let limits = QueueConfig {
    ///         max_queue_size: 1024,
    ///         ..QueueConfig::default()
    ///     };
    ///     DuckDBSink::builder(connection, "events")
    ///         .queue(limits)
    ///         .auto_create_table(true)
    ///         .build()
    ///         .await
    /// }
    /// ```
    pub fn builder(connection: Connection, table: &str) -> SinkBuilder<Self> {
        let table = table.to_owned();
        SinkBuilder::new(move |queue, create| Self::start(connection, &table, queue, create))
    }

    fn start(
        mut connection: Connection,
        table: &str,
        queue: QueueConfig,
        create: bool,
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
        if create {
            create_table(&mut connection, &table)?;
        }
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

    /// Waits for pending writes and keeps the sink open.
    ///
    /// ```rust
    /// # use monotelemetry_duckdb::DuckDBSink;
    /// async fn checkpoint(sink: &DuckDBSink) {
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
    /// # use monotelemetry_duckdb::DuckDBSink;
    /// async fn finish(sink: &DuckDBSink) {
    ///     sink.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        self.batch.shutdown().await;
    }
}

fn create_table(connection: &mut Connection, table: &str) -> io::Result<()> {
    let probe = format!("SELECT * FROM {table} LIMIT 0");
    if connection.prepare(&probe).is_ok() {
        return Ok(());
    }
    let ddl = include_str!("../schema.sql").replace("events", table);
    let tx = connection.transaction().map_err(io::Error::other)?;
    let Err(error) = tx.execute_batch(&ddl) else {
        return tx.commit().map_err(io::Error::other);
    };
    tx.rollback().map_err(io::Error::other)?;
    let message = error.to_string();
    if message.contains("already exists") || message.contains("Catalog write-write conflict") {
        for delay in [0, 5, 10, 20, 40, 80, 160] {
            thread::sleep(Duration::from_millis(delay));
            if connection.prepare(&probe).is_ok() {
                return Ok(());
            }
        }
    }
    Err(io::Error::other(error))
}

impl Sink for DuckDBSink {
    fn emit(&self, event: Event) {
        self.batch.emit(event);
    }
}
