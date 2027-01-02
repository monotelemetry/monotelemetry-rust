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

pub use clickhouse;
use clickhouse::Client;
use clickhouse::error::Error;
use monotelemetry::Event;
use monotelemetry::Sink;
use monotelemetry::sink::suppress;
use monotelemetry_batch::Batch;
use monotelemetry_batch::QueueConfig;
use monotelemetry_batch::write_error;
use tokio::runtime::Builder;

/// Writes batches of events to a ClickHouse table in the client’s selected database. Clones share
/// one writer. Delivery failures are reported on standard error.
///
/// ```rust
/// use monotelemetry_clickhouse::ClickHouseSink;
///
/// async fn record(output: ClickHouseSink) {
///     let app = monotelemetry::Emitter::builder()
///         .sink(output.clone())
///         .build();
///     monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
///     output.shutdown().await;
/// }
/// ```
#[derive(Clone)]
pub struct ClickHouseSink {
    batch: Batch,
}

impl ClickHouseSink {
    /// Accepts an unqualified table name using ASCII letters, digits and underscores, starting with a letter or underscore. Invalid names fail at setup. See the [table setup](https://monotelemetry.io/docs/clickhouse).
    ///
    /// ```rust
    /// use monotelemetry_clickhouse::ClickHouseSink;
    /// use monotelemetry_clickhouse::clickhouse::Client;
    ///
    /// fn output(client: Client) -> std::io::Result<ClickHouseSink> {
    ///     ClickHouseSink::new(client, "events")
    /// }
    /// ```
    pub fn new(client: Client, table: &str) -> io::Result<Self> {
        Self::start(client, table, QueueConfig::default(), false)
    }

    /// Configures queue limits and optional table creation.
    ///
    /// ```rust
    /// use monotelemetry_clickhouse::ClickHouseSink;
    /// use monotelemetry_clickhouse::clickhouse::Client;
    ///
    /// async fn output(client: Client) -> std::io::Result<ClickHouseSink> {
    ///     ClickHouseSink::builder(client, "events")
    ///         .max_queue_size(1024)
    ///         .max_buffered_bytes(16 * 1024 * 1024)
    ///         .auto_create_table(true)
    ///         .build()
    ///         .await
    /// }
    /// ```
    pub fn builder(client: Client, table: &str) -> ClickHouseSinkBuilder {
        ClickHouseSinkBuilder {
            client,
            table: table.to_owned(),
            queue: QueueConfig::default(),
            auto_create_table: false,
        }
    }

    fn start(client: Client, table: &str, queue: QueueConfig, create: bool) -> io::Result<Self> {
        if table.is_empty()
            || table.as_bytes()[0].is_ascii_digit()
            || !table
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_')
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected an unqualified ClickHouse table name",
            ));
        }
        let client = client
            .with_header("Connection", "close")
            .with_setting("param_table", table)
            .with_setting("async_insert", "0")
            .with_setting("wait_end_of_query", "1")
            .with_setting("date_time_input_format", "best_effort")
            .with_setting("date_time_overflow_behavior", "throw")
            .with_setting("json_type_escape_dots_in_keys", "1")
            .with_setting("input_format_try_infer_dates", "0")
            .with_setting("input_format_try_infer_datetimes", "0")
            .with_setting("input_format_json_try_infer_numbers_from_strings", "0")
            .with_setting("input_format_json_read_bools_as_numbers", "0");
        let mut runtime = None;
        if create {
            let ddl = include_str!("../schema.sql").replacen(
                "CREATE TABLE events",
                "CREATE TABLE IF NOT EXISTS {table:Identifier}",
                1,
            );
            let rt = Builder::new_current_thread().enable_all().build()?;
            rt.block_on(async {
                tokio::time::timeout(Duration::from_secs(10), client.query(&ddl).execute())
                    .await
                    .map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::TimedOut,
                            "ClickHouse table creation timed out",
                        )
                    })?
                    .map_err(|_| io::Error::other("ClickHouse table creation failed"))
            })?;
            runtime = Some(rt);
        }
        let batch = Batch::with_queue("ClickHouseSink", queue, move |events| {
            const TIMEOUT: Duration = Duration::from_secs(5);
            const INSERT: &str = "INSERT INTO {table:Identifier} (time, name, body, source, context) \
                                  FORMAT JSONEachRow";
            let mut data = Vec::new();
            for event in events {
                serde_json::to_writer(&mut data, event)?;
                data.push(b'\n');
            }
            let runtime = match &runtime {
                Some(runtime) => runtime,
                None => runtime.insert(Builder::new_current_thread().enable_all().build()?),
            };
            runtime.block_on(async {
                let mut insert = client
                    .insert_formatted_with(INSERT)
                    .with_timeouts(Some(TIMEOUT), Some(TIMEOUT));
                insert.send(data.into()).await.map_err(insert_error)?;
                insert.end().await.map_err(insert_error)
            })
        })?;
        Ok(Self { batch })
    }

    /// Waits for pending writes and keeps the sink open.
    ///
    /// ```rust
    /// # use monotelemetry_clickhouse::ClickHouseSink;
    /// async fn checkpoint(sink: &ClickHouseSink) {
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
    /// # use monotelemetry_clickhouse::ClickHouseSink;
    /// async fn finish(sink: &ClickHouseSink) {
    ///     sink.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        self.batch.shutdown().await;
    }
}

/// Configures a [`ClickHouseSink`] through [`ClickHouseSink::builder`].
///
/// ```rust
/// use monotelemetry_clickhouse::ClickHouseSinkBuilder;
///
/// fn small_queue(builder: ClickHouseSinkBuilder) -> ClickHouseSinkBuilder {
///     builder.max_queue_size(256).max_buffered_bytes(1024 * 1024)
/// }
/// ```
pub struct ClickHouseSinkBuilder {
    client: Client,
    table: String,
    queue: QueueConfig,
    auto_create_table: bool,
}

impl ClickHouseSinkBuilder {
    /// Sets the maximum number of queued events. Defaults to 8,192.
    ///
    /// ```rust
    /// # use monotelemetry_clickhouse::ClickHouseSinkBuilder;
    /// # fn configure(builder: ClickHouseSinkBuilder) {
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
    /// # use monotelemetry_clickhouse::ClickHouseSinkBuilder;
    /// # fn configure(builder: ClickHouseSinkBuilder) {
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
    /// # use monotelemetry_clickhouse::ClickHouseSinkBuilder;
    /// # fn configure(builder: ClickHouseSinkBuilder) {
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
    /// # use monotelemetry_clickhouse::{ClickHouseSink, ClickHouseSinkBuilder};
    /// # async fn open(builder: ClickHouseSinkBuilder) -> std::io::Result<ClickHouseSink> {
    /// builder.build().await
    /// # }
    /// ```
    pub async fn build(self) -> io::Result<ClickHouseSink> {
        if self.queue.max_queue_size == 0 || self.queue.max_buffered_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "queue limits must be positive",
            ));
        }
        let start = move || {
            ClickHouseSink::start(self.client, &self.table, self.queue, self.auto_create_table)
        };
        if !self.auto_create_table {
            return start();
        }
        let (send, receive) = flume::bounded(1);
        thread::Builder::new()
            .name("ClickHouseSink-setup".into())
            .spawn(move || {
                let _ = send.send(suppress(start));
            })?;
        receive.recv_async().await.map_err(io::Error::other)?
    }
}

impl Sink for ClickHouseSink {
    fn emit(&self, event: Event) {
        self.batch.emit(event);
    }
}

fn insert_error(error: Error) -> io::Error {
    match error {
        Error::TimedOut => io::Error::new(io::ErrorKind::TimedOut, "ClickHouse insert timed out"),
        Error::BadResponse(message) => {
            if let Some(code) = message.strip_prefix("Code: ")
                && let Some((code, _)) = code.split_once('.')
                && let Ok(code) = code.parse::<u32>()
            {
                return write_error(format!("ClickHouse rejected insert (code {code})"));
            }
            write_error("ClickHouse rejected insert")
        }
        Error::InvalidParams(_) => io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid ClickHouse connection parameters",
        ),
        _ => write_error("ClickHouse insert failed"),
    }
}
