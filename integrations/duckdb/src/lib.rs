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

pub use duckdb;
use duckdb::Connection;
use monotelemetry_batch::Batch;
pub use monotelemetry_batch::QueueConfig;
use monotelemetry_batch::write_error;
use monotelemetry_core::Drain;
use monotelemetry_core::Event;
use monotelemetry_core::Sink;

#[derive(Clone)]
pub struct DuckDBSink {
    batch: Batch,
}

impl DuckDBSink {
    pub fn new(connection: Connection, table: &str) -> io::Result<Self> {
        Self::with_queue(connection, table, QueueConfig::default())
    }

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

    pub async fn flush(&self) {
        self.batch.flush().await
    }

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
