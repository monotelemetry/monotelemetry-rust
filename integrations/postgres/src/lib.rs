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

use std::future::poll_fn;
use std::io;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use monotelemetry::Event;
use monotelemetry::Sink;
use monotelemetry::diagnostic;
use monotelemetry::event::Value;
use monotelemetry::suppress;
use monotelemetry_batch::Batch;
use monotelemetry_batch::QueueConfig;
use monotelemetry_batch::write_error;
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
///     let app = monotelemetry::Emitter::builder()
///         .sink(output.clone())
///         .build();
///     monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
///     output.shutdown().await;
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
        let (runtime, target) = prepare(table)?;
        Self::start(runtime, pool, &target, QueueConfig::default())
    }

    /// Configures queue limits and optional table creation. Create the builder inside the pool's
    /// Tokio runtime.
    ///
    /// ```rust
    /// use monotelemetry_postgres::PostgresSink;
    /// use monotelemetry_postgres::sqlx::PgPool;
    ///
    /// async fn output(pool: PgPool) -> std::io::Result<PostgresSink> {
    ///     PostgresSink::builder(pool, "events")
    ///         .max_queue_size(1024)
    ///         .max_buffered_bytes(16 * 1024 * 1024)
    ///         .auto_create_table(true)
    ///         .build()
    ///         .await
    /// }
    /// ```
    pub fn builder(pool: PgPool, table: &str) -> PostgresSinkBuilder {
        PostgresSinkBuilder {
            pool,
            prepared: prepare(table),
            queue: QueueConfig::default(),
            auto_create_table: false,
        }
    }

    fn start(runtime: Handle, pool: PgPool, target: &str, queue: QueueConfig) -> io::Result<Self> {
        let sql: Arc<str> = format!(
            "INSERT INTO {target} (time, name, body, source, context)
             SELECT * FROM jsonb_to_recordset($1) AS e(
                 time timestamptz, name text, body jsonb, source jsonb, context jsonb)"
        )
        .into();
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

    /// Waits for pending writes and keeps the sink open.
    ///
    /// ```rust
    /// # use monotelemetry_postgres::PostgresSink;
    /// async fn checkpoint(sink: &PostgresSink) {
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
    /// # use monotelemetry_postgres::PostgresSink;
    /// async fn finish(sink: &PostgresSink) {
    ///     sink.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        self.batch.shutdown().await;
    }
}

/// Configures a [`PostgresSink`] through [`PostgresSink::builder`].
///
/// ```rust
/// use monotelemetry_postgres::PostgresSinkBuilder;
///
/// fn small_queue(builder: PostgresSinkBuilder) -> PostgresSinkBuilder {
///     builder.max_queue_size(256).max_buffered_bytes(1024 * 1024)
/// }
/// ```
pub struct PostgresSinkBuilder {
    pool: PgPool,
    prepared: io::Result<(Handle, String)>,
    queue: QueueConfig,
    auto_create_table: bool,
}

impl PostgresSinkBuilder {
    /// Limits events waiting or being written. Defaults to 8,192.
    ///
    /// ```rust
    /// # use monotelemetry_postgres::PostgresSinkBuilder;
    /// # fn configure(builder: PostgresSinkBuilder) {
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
    /// # use monotelemetry_postgres::PostgresSinkBuilder;
    /// # fn configure(builder: PostgresSinkBuilder) {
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
    /// # use monotelemetry_postgres::PostgresSinkBuilder;
    /// # fn configure(builder: PostgresSinkBuilder) {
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
    /// # use monotelemetry_postgres::{PostgresSink, PostgresSinkBuilder};
    /// # async fn open(builder: PostgresSinkBuilder) -> std::io::Result<PostgresSink> {
    /// builder.build().await
    /// # }
    /// ```
    pub async fn build(self) -> io::Result<PostgresSink> {
        if self.queue.max_queue_size == 0 || self.queue.max_buffered_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "queue limits must be positive",
            ));
        }
        let (runtime, target) = self.prepared?;
        if self.auto_create_table {
            let mut setup = pin!(async {
                timeout(Duration::from_secs(10), create_table(&self.pool, &target)).await
            });
            poll_fn(|cx| {
                let _guard = runtime.enter();
                suppress(|| setup.as_mut().poll(cx))
            })
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "PostgreSQL table setup timed out")
            })??;
        }
        PostgresSink::start(runtime, self.pool, &target, self.queue)
    }
}

impl Sink for PostgresSink {
    fn emit(&self, event: Event) {
        if event.name.contains('\0')
            || event
                .context
                .iter()
                .any(|(key, value)| key.contains('\0') || value.contains('\0'))
            || event
                .body
                .iter()
                .chain(event.source.iter())
                .any(|(key, value)| key.contains('\0') || has_nul(value))
        {
            diagnostic(
                "PostgresSink",
                "dropped an invalid event (NUL in JSON string)",
                "",
            );
            return;
        }
        self.batch.emit(event);
    }
}

fn has_nul(value: &Value) -> bool {
    match value {
        Value::String(s) => s.as_str().contains('\0'),
        Value::Array(items) => items.iter().any(has_nul),
        Value::Object(fields) => fields.iter().any(|(k, v)| k.contains('\0') || has_nul(v)),
        _ => false,
    }
}

async fn create_table(pool: &PgPool, target: &str) -> io::Result<()> {
    let exists = || {
        sqlx::query_scalar::<_, bool>("SELECT to_regclass($1) IS NOT NULL")
            .bind(target)
            .fetch_one(pool)
    };
    if exists()
        .await
        .map_err(|_| io::Error::other("PostgreSQL table lookup failed"))?
    {
        return Ok(());
    }
    let ddl = include_str!("../schema.sql").replace("events", target);
    match sqlx::raw_sql(AssertSqlSafe(ddl)).execute(pool).await {
        Ok(_) => Ok(()),
        Err(sqlx::Error::Database(db)) => match db.code().as_deref() {
            Some("42P07" | "23505") if exists().await.unwrap_or(false) => Ok(()),
            Some("42501") => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "PostgreSQL table creation denied",
            )),
            Some("3F000") => Err(io::Error::new(
                io::ErrorKind::NotFound,
                "PostgreSQL schema does not exist",
            )),
            _ => Err(io::Error::other("PostgreSQL rejected table creation")),
        },
        Err(_) => Err(io::Error::other("PostgreSQL table creation failed")),
    }
}

fn prepare(table: &str) -> io::Result<(Handle, String)> {
    let runtime = Handle::try_current().map_err(io::Error::other)?;
    Ok((runtime, table_name(table)?))
}

fn table_name(table: &str) -> io::Result<String> {
    let valid = |part: &str| {
        !part.is_empty()
            && part.len() <= 63
            && !part.as_bytes()[0].is_ascii_digit()
            && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
    };
    match table.split_once('.') {
        Some((schema, name)) if valid(schema) && valid(name) => {
            Ok(format!("\"{schema}\".\"{name}\""))
        }
        None if valid(table) => Ok(format!("\"{table}\"")),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid PostgreSQL table name",
        )),
    }
}
