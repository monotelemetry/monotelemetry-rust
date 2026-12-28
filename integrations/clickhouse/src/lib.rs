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

pub use clickhouse;
use clickhouse::Client;
use clickhouse::error::Error;
use monotelemetry_batch::Batch;
pub use monotelemetry_batch::QueueConfig;
use monotelemetry_batch::write_error;
use monotelemetry_core::Drain;
use monotelemetry_core::Event;
use monotelemetry_core::Sink;
use tokio::runtime::Builder;

/// Writes batches of events to a ClickHouse table in the client’s selected database. Clones share
/// one writer. Delivery failures are reported on standard error.
///
/// ```rust
/// use monotelemetry_clickhouse::ClickHouseSink;
///
/// async fn record(output: ClickHouseSink) {
///     let app = monotelemetry::Emitter::builder().sink(output).build();
///     monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
///     app.shutdown().await;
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
        Self::with_queue(client, table, QueueConfig::default())
    }

    /// Sets explicit event and byte limits. Use positive values. Events that exceed the available
    /// capacity are dropped with a diagnostic.
    ///
    /// ```rust
    /// use monotelemetry_clickhouse::ClickHouseSink;
    /// use monotelemetry_clickhouse::QueueConfig;
    /// use monotelemetry_clickhouse::clickhouse::Client;
    ///
    /// fn output(client: Client) -> std::io::Result<ClickHouseSink> {
    ///     let limits = QueueConfig {
    ///         max_queue_size: 1024,
    ///         ..QueueConfig::default()
    ///     };
    ///     ClickHouseSink::with_queue(client, "events", limits)
    /// }
    /// ```
    pub fn with_queue(client: Client, table: &str, queue: QueueConfig) -> io::Result<Self> {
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

    /// Waits for earlier write attempts and keeps the sink open. A completed flush does not confirm
    /// delivery.
    ///
    /// ```rust
    /// async fn checkpoint(output: &monotelemetry_clickhouse::ClickHouseSink) {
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
    /// async fn finish(output: &monotelemetry_clickhouse::ClickHouseSink) {
    ///     output.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        self.batch.shutdown().await
    }
}

impl Sink for ClickHouseSink {
    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.batch.drain(drain);
    }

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
