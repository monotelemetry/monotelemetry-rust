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
use std::sync::Arc;
use std::time::Duration;

use monotelemetry_batch::Batch;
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
use tokio::time::timeout;

#[derive(Clone)]
pub struct PostgresSink {
    batch: Batch,
}

impl PostgresSink {
    pub fn new(pool: PgPool, table: &str) -> io::Result<Self> {
        let sql = insert_sql(table)?;
        let runtime = Handle::try_current().map_err(io::Error::other)?;
        let batch = Batch::new("PostgresSink", move |events| {
            const TIMEOUT: Duration = Duration::from_secs(10);
            let result = runtime
                .block_on(async {
                    let insert = sqlx::query(AssertSqlSafe(sql.clone())).bind(Json(events));
                    timeout(TIMEOUT, insert.execute(&pool)).await
                })
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "PostgreSQL write timed out"))?
                .map_err(|error| {
                    let reason = match &error {
                        sqlx::Error::PoolClosed => "connection pool is closed",
                        sqlx::Error::PoolTimedOut => "connection pool timed out",
                        sqlx::Error::Database(db) => match db.code().as_deref() {
                            Some("42P01") => "table does not exist",
                            Some("42703") => "column does not exist",
                            Some("42501") => "permission denied",
                            _ => "database rejected the insert",
                        },
                        _ => "PostgreSQL connection or query failed",
                    };
                    io::Error::other(reason)
                })?;
            if result.rows_affected() != events.len() as u64 {
                return Err(io::Error::other("PostgreSQL did not insert the full batch"));
            }
            Ok(())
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

impl Sink for PostgresSink {
    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.batch.drain(drain);
    }

    fn emit(&self, event: &Event<'_>) {
        self.batch.emit_checked(event, |row| {
            !row.name.contains('\0')
                && row
                    .context
                    .iter()
                    .all(|(key, value)| !key.contains('\0') && !value.contains('\0'))
                && row
                    .body
                    .iter()
                    .chain(&row.source)
                    .all(|(key, value)| !key.contains('\0') && !has_nul(value))
        });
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
