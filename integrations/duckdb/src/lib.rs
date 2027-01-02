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
use monotelemetry::sink::suppress;
use monotelemetry_batch::Batch;
use monotelemetry_batch::QueueConfig;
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
    /// use monotelemetry_duckdb::duckdb::Connection;
    ///
    /// async fn output(connection: Connection) -> std::io::Result<DuckDBSink> {
    ///     DuckDBSink::builder(connection, "events")
    ///         .max_queue_size(1024)
    ///         .max_buffered_bytes(16 * 1024 * 1024)
    ///         .auto_create_table(true)
    ///         .build()
    ///         .await
    /// }
    /// ```
    pub fn builder(connection: Connection, table: &str) -> DuckDBSinkBuilder {
        DuckDBSinkBuilder {
            connection,
            table: table.to_owned(),
            queue: QueueConfig::default(),
            auto_create_table: false,
        }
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

/// Configures a [`DuckDBSink`] through [`DuckDBSink::builder`].
///
/// ```rust
/// use monotelemetry_duckdb::DuckDBSinkBuilder;
///
/// fn small_queue(builder: DuckDBSinkBuilder) -> DuckDBSinkBuilder {
///     builder.max_queue_size(256).max_buffered_bytes(1024 * 1024)
/// }
/// ```
pub struct DuckDBSinkBuilder {
    connection: Connection,
    table: String,
    queue: QueueConfig,
    auto_create_table: bool,
}

impl DuckDBSinkBuilder {
    /// Sets the maximum number of queued events. Defaults to 8,192.
    ///
    /// ```rust
    /// # use monotelemetry_duckdb::DuckDBSinkBuilder;
    /// # fn configure(builder: DuckDBSinkBuilder) {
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
    /// # use monotelemetry_duckdb::DuckDBSinkBuilder;
    /// # fn configure(builder: DuckDBSinkBuilder) {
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
    /// # use monotelemetry_duckdb::DuckDBSinkBuilder;
    /// # fn configure(builder: DuckDBSinkBuilder) {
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
    /// # use monotelemetry_duckdb::{DuckDBSink, DuckDBSinkBuilder};
    /// # async fn open(builder: DuckDBSinkBuilder) -> std::io::Result<DuckDBSink> {
    /// builder.build().await
    /// # }
    /// ```
    pub async fn build(self) -> io::Result<DuckDBSink> {
        if self.queue.max_queue_size == 0 || self.queue.max_buffered_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "queue limits must be positive",
            ));
        }
        let start = move || {
            DuckDBSink::start(
                self.connection,
                &self.table,
                self.queue,
                self.auto_create_table,
            )
        };
        if !self.auto_create_table {
            return start();
        }
        let (send, receive) = flume::bounded(1);
        thread::Builder::new()
            .name("DuckDBSink-setup".into())
            .spawn(move || {
                let _ = send.send(suppress(start));
            })?;
        receive.recv_async().await.map_err(io::Error::other)?
    }
}

impl Sink for DuckDBSink {
    fn emit(&self, event: Event) {
        self.batch.emit(event);
    }
}
