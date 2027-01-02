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
use std::sync::Mutex;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use monotelemetry::Event;
use monotelemetry::Sink;
use monotelemetry::diagnostic;
use monotelemetry::event::Value;
use monotelemetry::suppress;
pub use scopedb_client;
use scopedb_client::AppendFailurePolicy;
use scopedb_client::AppendOutcome;
use scopedb_client::AppendStream;
use scopedb_client::AppendTrySendError;
use scopedb_client::CatalogMutationOutcome;
use scopedb_client::CatalogOptions;
use scopedb_client::ErrorKind;
use scopedb_client::Table;
use tokio::runtime::Builder;
use tokio::sync::oneshot;

/// Appends events to a ScopeDB table through a buffered stream. Clones share one writer. Delivery
/// failures are reported on standard error.
///
/// ```rust
/// use monotelemetry_scopedb::ScopeDBSink;
///
/// async fn record(output: ScopeDBSink) {
///     let app = monotelemetry::Emitter::builder()
///         .sink(output.clone())
///         .build();
///     monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
///     output.shutdown().await;
/// }
/// ```
#[derive(Clone)]
pub struct ScopeDBSink {
    state: Arc<State>,
}

struct State {
    stream: Mutex<AppendStream>,
    max_queue_size: usize,
    stop: tokio::sync::mpsc::Sender<()>,
}

impl ScopeDBSink {
    /// Opens an append stream for the selected table. Stream setup errors are returned to the caller. See the [table setup](https://monotelemetry.io/docs/scopedb).
    ///
    /// ```rust
    /// use monotelemetry_scopedb::ScopeDBSink;
    /// use monotelemetry_scopedb::scopedb_client::Client;
    ///
    /// fn output(client: &Client) -> std::io::Result<ScopeDBSink> {
    ///     ScopeDBSink::new(client.table("events"))
    /// }
    /// ```
    pub fn new(table: Table) -> io::Result<Self> {
        let (ready, started) = mpsc::sync_channel(1);
        Self::builder(table).start(move |result| {
            let _ = ready.send(result);
        })?;
        started.recv().map_err(io::Error::other)?
    }

    /// Configures queue limits and optional table creation.
    ///
    /// ```rust
    /// use monotelemetry_scopedb::ScopeDBSink;
    /// use monotelemetry_scopedb::scopedb_client::Client;
    ///
    /// async fn output(client: &Client) -> std::io::Result<ScopeDBSink> {
    ///     ScopeDBSink::builder(client.table("events"))
    ///         .max_queue_size(1024)
    ///         .max_buffered_bytes(16 * 1024 * 1024)
    ///         .auto_create_table(true)
    ///         .build()
    ///         .await
    /// }
    /// ```
    pub fn builder(table: Table) -> ScopeDBSinkBuilder {
        ScopeDBSinkBuilder {
            table,
            max_queue_size: 8192,
            max_buffered_bytes: 16 * 1024 * 1024,
            auto_create_table: false,
        }
    }

    /// Waits for pending writes and keeps the sink open.
    ///
    /// ```rust
    /// # use monotelemetry_scopedb::ScopeDBSink;
    /// async fn checkpoint(sink: &ScopeDBSink) {
    ///     sink.flush().await;
    /// }
    /// ```
    pub async fn flush(&self) {
        let stream = self.state.stream.lock().unwrap().clone();
        if stream.flush().await.is_err() {
            diagnostic("ScopeDB", "flush failed", "");
        }
    }

    /// Finishes pending writes and stops the worker for all clones. Finish producers first.
    /// If the wait is cancelled, call this again to wait for completion.
    ///
    /// ```rust
    /// # use monotelemetry_scopedb::ScopeDBSink;
    /// async fn finish(sink: &ScopeDBSink) {
    ///     sink.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        let _ = self.state.stop.try_send(());
        self.state.stop.closed().await;
    }
}

/// Configures a [`ScopeDBSink`] through [`ScopeDBSink::builder`].
///
/// ```rust
/// use monotelemetry_scopedb::ScopeDBSinkBuilder;
///
/// fn small_queue(builder: ScopeDBSinkBuilder) -> ScopeDBSinkBuilder {
///     builder.max_queue_size(256).max_buffered_bytes(1024 * 1024)
/// }
/// ```
pub struct ScopeDBSinkBuilder {
    table: Table,
    max_queue_size: usize,
    max_buffered_bytes: usize,
    auto_create_table: bool,
}

impl ScopeDBSinkBuilder {
    /// Limits events waiting or being written. Defaults to 8,192.
    ///
    /// ```rust
    /// # use monotelemetry_scopedb::ScopeDBSinkBuilder;
    /// # fn configure(builder: ScopeDBSinkBuilder) {
    /// let builder = builder.max_queue_size(1024);
    /// # }
    /// ```
    pub fn max_queue_size(mut self, limit: usize) -> Self {
        self.max_queue_size = limit;
        self
    }

    /// Sets the byte budget for buffered events. Defaults to 16 MiB.
    ///
    /// ```rust
    /// # use monotelemetry_scopedb::ScopeDBSinkBuilder;
    /// # fn configure(builder: ScopeDBSinkBuilder) {
    /// let builder = builder.max_buffered_bytes(8 * 1024 * 1024);
    /// # }
    /// ```
    pub fn max_buffered_bytes(mut self, limit: usize) -> Self {
        self.max_buffered_bytes = limit;
        self
    }

    /// Creates a missing table during setup and leaves existing tables unchanged. Defaults to
    /// `false`.
    ///
    /// ```rust
    /// # use monotelemetry_scopedb::ScopeDBSinkBuilder;
    /// # fn configure(builder: ScopeDBSinkBuilder) {
    /// let builder = builder.auto_create_table(true);
    /// # }
    /// ```
    pub fn auto_create_table(mut self, enabled: bool) -> Self {
        self.auto_create_table = enabled;
        self
    }

    /// Opens the sink. Invalid queue limits and table setup failures return an error.
    ///
    /// ```rust
    /// # use monotelemetry_scopedb::{ScopeDBSink, ScopeDBSinkBuilder};
    /// # async fn open(builder: ScopeDBSinkBuilder) -> std::io::Result<ScopeDBSink> {
    /// builder.build().await
    /// # }
    /// ```
    pub async fn build(self) -> io::Result<ScopeDBSink> {
        let (ready, started) = oneshot::channel();
        self.start(move |result| {
            let _ = ready.send(result);
        })?;
        started.await.map_err(io::Error::other)?
    }

    fn start(self, ready: impl FnOnce(io::Result<ScopeDBSink>) + Send + 'static) -> io::Result<()> {
        let max_permits = tokio::sync::Semaphore::MAX_PERMITS;
        if !(1..=max_permits).contains(&self.max_queue_size)
            || !(1..=max_permits.min(u32::MAX as usize)).contains(&self.max_buffered_bytes)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid ScopeDB queue limits",
            ));
        }
        thread::Builder::new()
            .name("monotelemetry-scopedb".into())
            .spawn(move || {
                suppress(|| {
                    let runtime = match Builder::new_current_thread().enable_all().build() {
                        Ok(runtime) => runtime,
                        Err(error) => return ready(Err(error)),
                    };
                    runtime.block_on(async move {
                        let max_queue_size = self.max_queue_size;
                        let stream = match self.open().await {
                            Ok(stream) => stream,
                            Err(error) => return ready(Err(error)),
                        };
                        let (stop, mut stopping) = tokio::sync::mpsc::channel(1);
                        ready(Ok(ScopeDBSink {
                            state: Arc::new(State {
                                stream: Mutex::new(stream.clone()),
                                max_queue_size,
                                stop,
                            }),
                        }));
                        stopping.recv().await;
                        if stream.shutdown().await.is_err() {
                            diagnostic("ScopeDB", "shutdown failed", "");
                        }
                    });
                })
            })?;
        Ok(())
    }

    async fn open(self) -> io::Result<AppendStream> {
        if self.auto_create_table {
            tokio::time::timeout(Duration::from_secs(15), create_table(&self.table))
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "ScopeDB table setup timed out")
                })??;
        }
        self.table
            .append_stream()
            .failure_policy(AppendFailurePolicy::Continue)
            .max_batch_rows(self.max_queue_size.min(256))
            .flush_interval(Duration::from_millis(200))
            .channel_capacity(self.max_queue_size)
            .max_buffered_bytes(self.max_buffered_bytes)
            .attempt_timeout(Duration::from_secs(5))
            .on_batch_failure(|failure| {
                let reason = match failure.outcome {
                    AppendOutcome::Failed => "rejected the batch",
                    _ => "could not confirm the batch write",
                };
                if let Some(status) = failure.error.http_status() {
                    diagnostic("ScopeDB", reason, format_args!("HTTP {status}"));
                } else {
                    diagnostic("ScopeDB", reason, "");
                }
            })
            .build()
            .map_err(io::Error::other)
    }
}

impl Sink for ScopeDBSink {
    fn emit(&self, mut row: Event) {
        for (_, value) in row.body.iter_mut() {
            encode_integers(value);
        }
        if row.source.iter().any(|(_, value)| needs_encoding(value)) {
            for (_, value) in row.source.iter_mut() {
                encode_integers(value);
            }
        }
        let stream = self.state.stream.lock().unwrap();
        let result = if stream.stats().pending_rows >= self.state.max_queue_size as u64 {
            Err(AppendTrySendError::BufferFull)
        } else {
            stream.try_send(&row)
        };
        drop(stream);
        if let Err(error) = result {
            let reason = match error {
                AppendTrySendError::BufferFull => "dropped an event because the queue is full",
                AppendTrySendError::Closed => "dropped an event because the stream is closed",
                _ => "dropped an invalid or oversized event",
            };
            diagnostic("ScopeDB", reason, "");
        }
    }
}

async fn create_table(table: &Table) -> io::Result<()> {
    let catalog = table.catalog().raw();
    let mut definition: serde_json::Value = serde_json::from_str(include_str!("../catalog.json"))?;
    definition["name"] = table_name(table)?.into();
    for attempt in 0..=3 {
        match catalog.get().await {
            Ok(_) => return Ok(()),
            Err(error)
                if error.kind() == ErrorKind::NotFound && error.code() == Some("not_found") => {}
            Err(error) => return Err(catalog_error(error)),
        }
        if attempt == 3 {
            break;
        }
        let preview = catalog
            .apply(
                &definition,
                CatalogOptions {
                    dry_run: true,
                    ..Default::default()
                },
            )
            .await
            .map_err(catalog_error)?;
        if preview.before.is_some() {
            return Ok(());
        }
        if preview.destructive
            || preview.after.as_ref().and_then(|t| t.get("name")) != definition.get("name")
        {
            return Err(io::Error::other("unexpected ScopeDB table creation plan"));
        }
        match catalog
            .apply(
                &definition,
                CatalogOptions {
                    expected_version: Some(preview.version),
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => return Ok(()),
            Err(error)
                if error.kind() == ErrorKind::ConditionNotMatch
                    && error.code() == Some("precondition_failed")
                    && error.catalog_outcome() == Some(CatalogMutationOutcome::Rejected) => {}
            Err(error) => return Err(catalog_error(error)),
        }
    }
    Err(io::Error::other(
        "ScopeDB catalog changed during table creation",
    ))
}

fn table_name(table: &Table) -> io::Result<String> {
    let identifier = table.identifier();
    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "invalid ScopeDB table name");
    let (_, quoted) = identifier.rsplit_once(".`").ok_or_else(invalid)?;
    let mut chars = quoted.strip_suffix('`').ok_or_else(invalid)?.chars();
    let mut name = String::new();
    while let Some(c) = chars.next() {
        if c != '\\' {
            name.push(c);
            continue;
        }
        name.push(match chars.next() {
            Some(c @ ('`' | '\\')) => c,
            Some('t') => '\t',
            Some('r') => '\r',
            Some('n') => '\n',
            Some('x') => {
                let mut digit = || {
                    chars
                        .next()
                        .and_then(|c| c.to_digit(16))
                        .ok_or_else(invalid)
                };
                char::from((digit()? * 16 + digit()?) as u8)
            }
            _ => return Err(invalid()),
        });
    }
    Ok(name)
}

fn catalog_error(error: scopedb_client::Error) -> io::Error {
    io::Error::other(format!(
        "ScopeDB table setup failed ({})",
        error.kind().as_str()
    ))
}

fn needs_encoding(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(needs_encoding),
        Value::Object(fields) => fields.iter().any(|(_, v)| needs_encoding(v)),
        Value::Number(n) => n.as_u64().is_some_and(|u| u > i64::MAX as u64),
        _ => false,
    }
}

fn encode_integers(value: &mut Value) {
    match value {
        Value::Array(items) => {
            for item in items {
                encode_integers(item);
            }
        }
        Value::Object(fields) => {
            for (_, field) in fields.iter_mut() {
                encode_integers(field);
            }
        }
        Value::Number(n) => {
            if let Some(u) = n.as_u64()
                && u > i64::MAX as u64
            {
                *value = u.to_string().into();
            }
        }
        _ => {}
    }
}
