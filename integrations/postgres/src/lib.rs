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
use std::sync::Arc;
use std::time::Duration;

use monotelemetry_batch::Batch;
pub use monotelemetry_batch::QueueConfig;
use monotelemetry_batch::write_error;
use monotelemetry_core::__private::warn;
use monotelemetry_core::Drain;
use monotelemetry_core::Event;
use monotelemetry_core::Sink;
use pqb::query::Insert;
use serde_json::Value;
pub use sqlx;
use sqlx::AssertSqlSafe;
use sqlx::PgPool;
use sqlx::types::Json;
use tokio::runtime::Handle;
use tokio::time::sleep;
use tokio::time::timeout;

/// Writes events in batches through a SQLx PostgreSQL pool. Clones share one writer. Delivery
/// failures are reported on standard error.
///
/// ```rust
/// use monotelemetry_postgres::PostgresSink;
///
/// async fn record(output: PostgresSink) {
///     let app = monotelemetry::Emitter::builder().sink(output).build();
///     monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
///     app.shutdown().await;
/// }
/// ```
#[derive(Clone)]
pub struct PostgresSink {
    batch: Batch,
}

impl PostgresSink {
    /// Accepts `table` or `schema.table`. Returns an error for an invalid name or when called outside a Tokio runtime. The application owns the pool. See the [table setup](https://monotelemetry.io/docs/postgresql).
    ///
    /// ```rust
    /// use monotelemetry_postgres::PostgresSink;
    /// use monotelemetry_postgres::sqlx::PgPool;
    ///
    /// fn output(pool: PgPool) -> std::io::Result<PostgresSink> {
    ///     PostgresSink::new(pool, "events")
    /// }
    /// ```
    pub fn new(pool: PgPool, table: &str) -> io::Result<Self> {
        Self::with_queue(pool, table, QueueConfig::default())
    }

    /// Sets explicit event and byte limits. Use positive values. Events that exceed the available
    /// capacity are dropped with a diagnostic.
    ///
    /// ```rust
    /// use monotelemetry_postgres::PostgresSink;
    /// use monotelemetry_postgres::QueueConfig;
    /// use monotelemetry_postgres::sqlx::PgPool;
    ///
    /// fn output(pool: PgPool) -> std::io::Result<PostgresSink> {
    ///     let limits = QueueConfig {
    ///         max_queue_size: 1024,
    ///         ..QueueConfig::default()
    ///     };
    ///     PostgresSink::with_queue(pool, "events", limits)
    /// }
    /// ```
    pub fn with_queue(pool: PgPool, table: &str, queue: QueueConfig) -> io::Result<Self> {
        let sql = insert_sql(table)?;
        let runtime = Handle::try_current().map_err(io::Error::other)?;
        let batch = Batch::with_queue("PostgresSink", queue, move |events| {
            const TIMEOUT: Duration = Duration::from_secs(10);
            let result = runtime
                .block_on(async {
                    timeout(TIMEOUT, async {
                        let insert = || {
                            sqlx::query(AssertSqlSafe(sql.clone()))
                                .bind(Json(events))
                                .execute(&pool)
                        };
                        let mut result = insert().await;
                        for delay in [50, 200] {
                            let Err(sqlx::Error::Database(db)) = &result else {
                                break;
                            };
                            if !matches!(db.code().as_deref(), Some("40001" | "40P01")) {
                                break;
                            }
                            sleep(Duration::from_millis(delay)).await;
                            result = insert().await;
                        }
                        result
                    })
                    .await
                })
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "PostgreSQL write timed out"))?
                .map_err(|error| {
                    let reason = match &error {
                        sqlx::Error::PoolClosed => "connection pool is closed",
                        sqlx::Error::PoolTimedOut => "connection pool timed out",
                        sqlx::Error::Database(db) => match db.code().as_deref() {
                            Some("40001") => "serialization failure after retries, SQLSTATE 40001",
                            Some("40P01") => "deadlock after retries, SQLSTATE 40P01",
                            Some("42P01") => "table does not exist",
                            Some("42703") => "column does not exist",
                            Some("42501") => "permission denied",
                            _ => "database rejected the insert",
                        },
                        _ => "PostgreSQL connection or query failed",
                    };
                    write_error(reason)
                })?;
            if result.rows_affected() != events.len() as u64 {
                return Err(write_error("PostgreSQL did not insert the full batch"));
            }
            Ok(())
        })?;
        Ok(Self { batch })
    }

    /// Waits for earlier write attempts and keeps the sink open. A completed flush does not confirm
    /// delivery.
    ///
    /// ```rust
    /// async fn checkpoint(output: &monotelemetry_postgres::PostgresSink) {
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
    /// async fn finish(output: &monotelemetry_postgres::PostgresSink) {
    ///     output.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        self.batch.shutdown().await
    }
}

impl Sink for PostgresSink {
    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.batch.drain(drain);
    }

    fn emit(&self, event: Event) {
        if event.name.contains('\0')
            || event.source.callsite().any(|(_, text)| text.contains('\0'))
            || event
                .context
                .iter()
                .any(|(key, value)| key.contains('\0') || value.contains('\0'))
            || event
                .body
                .iter()
                .chain(
                    event
                        .source
                        .configured_fields()
                        .iter()
                        .map(|(k, v)| (k.as_str(), v)),
                )
                .any(|(key, value)| key.contains('\0') || has_nul(value))
        {
            warn(
                "PostgresSink",
                "dropped an invalid event (NUL in JSON string)",
            );
            return;
        }
        self.batch.emit(event);
    }
}

fn has_nul(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains('\0'),
        Value::Array(items) => items.iter().any(has_nul),
        Value::Object(fields) => fields
            .iter()
            .any(|(key, value)| key.contains('\0') || has_nul(value)),
        _ => false,
    }
}

fn insert_sql(table: &str) -> io::Result<Arc<str>> {
    let valid = |part: &str| {
        !part.is_empty()
            && part.len() <= 63
            && !part.as_bytes()[0].is_ascii_digit()
            && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
    };
    let insert = match table.split_once('.') {
        Some((schema, name)) if valid(schema) && valid(name) => {
            Insert::new().into_table((schema.to_owned(), name.to_owned()))
        }
        None if valid(table) => Insert::new().into_table(table.to_owned()),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid PostgreSQL table name",
            ));
        }
    };
    let mut sql = insert
        .columns(["time", "name", "body", "source", "context"])
        .to_sql();
    sql.push_str(
        " SELECT * FROM jsonb_to_recordset($1) AS e(
            time timestamptz, name text, body jsonb, source jsonb, context jsonb)",
    );
    Ok(sql.into())
}
