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
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

pub use monotelemetry_batch::QueueConfig;
use monotelemetry_core::__private::warn;
use monotelemetry_core::Drain;
use monotelemetry_core::Event;
use monotelemetry_core::Scope;
use monotelemetry_core::Sink;
pub use scopedb_client;
use scopedb_client::AppendFailurePolicy;
use scopedb_client::AppendOutcome;
use scopedb_client::AppendStream;
use scopedb_client::AppendTrySendError;
use scopedb_client::Table;
use serde_json::Value as Json;
use tokio::runtime::Builder;

/// Appends events to a ScopeDB table through a buffered stream. Clones share one writer. Delivery
/// failures are reported on standard error.
///
/// ```rust
/// use monotelemetry_scopedb::ScopeDBSink;
///
/// async fn record(output: ScopeDBSink) {
///     let app = monotelemetry::Emitter::builder().sink(output).build();
///     monotelemetry::event!(app, "file.uploaded", size_bytes = 4096);
///     app.shutdown().await;
/// }
/// ```
#[derive(Clone)]
pub struct ScopeDBSink {
    stream: AppendStream,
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
        Self::with_queue(table, QueueConfig::default())
    }

    /// Sets explicit event and byte limits. Use positive values. Events that exceed the available
    /// capacity are dropped with a diagnostic.
    ///
    /// ```rust
    /// use monotelemetry_scopedb::QueueConfig;
    /// use monotelemetry_scopedb::ScopeDBSink;
    /// use monotelemetry_scopedb::scopedb_client::Client;
    ///
    /// fn output(client: &Client) -> std::io::Result<ScopeDBSink> {
    ///     let limits = QueueConfig {
    ///         max_queue_size: 1024,
    ///         ..QueueConfig::default()
    ///     };
    ///     ScopeDBSink::with_queue(client.table("events"), limits)
    /// }
    /// ```
    pub fn with_queue(table: Table, queue: QueueConfig) -> io::Result<Self> {
        let builder = table
            .append_stream()
            .failure_policy(AppendFailurePolicy::Continue)
            .max_batch_rows(256)
            .flush_interval(Duration::from_millis(200))
            .channel_capacity(queue.max_queue_size)
            .max_buffered_bytes(queue.max_buffered_bytes)
            .attempt_timeout(Duration::from_secs(5))
            .on_batch_failure(|failure| {
                let reason = match failure.outcome {
                    AppendOutcome::Failed => "rejected the batch",
                    _ => "could not confirm the batch write",
                };
                if let Some(status) = failure.error.http_status() {
                    warn("ScopeDB", format_args!("{reason} (HTTP {status})"));
                } else {
                    warn("ScopeDB", reason);
                }
            });
        let (ready, started) = mpsc::sync_channel(1);
        let (stop, mut stopping) = tokio::sync::mpsc::channel(1);
        thread::Builder::new()
            .name("monotelemetry-scopedb".into())
            .spawn(move || {
                Scope::suppress(|| {
                    let runtime = match Builder::new_current_thread().enable_all().build() {
                        Ok(runtime) => runtime,
                        Err(error) => {
                            let _ = ready.send(Err(error));
                            return;
                        }
                    };
                    runtime.block_on(async move {
                        let stream = match builder.build() {
                            Ok(stream) => stream,
                            Err(error) => {
                                let _ = ready.send(Err(io::Error::other(error)));
                                return;
                            }
                        };
                        if ready.send(Ok(stream.clone())).is_ok() {
                            stopping.recv().await;
                        }
                        if stream.shutdown().await.is_err() {
                            warn("ScopeDB", "shutdown failed");
                        }
                    });
                })
            })?;
        let stream = started.recv().map_err(io::Error::other)??;
        Ok(Self { stream, stop })
    }

    /// Waits for earlier write attempts and keeps the sink open. A completed flush does not confirm
    /// delivery.
    ///
    /// ```rust
    /// async fn checkpoint(output: &monotelemetry_scopedb::ScopeDBSink) {
    ///     output.flush().await;
    /// }
    /// ```
    pub async fn flush(&self) {
        if self.stream.flush().await.is_err() {
            warn("ScopeDB", "flush failed");
        }
    }

    /// Stops accepting events through any clone and waits for pending writes. A separate flush is
    /// unnecessary.
    ///
    /// ```rust
    /// async fn finish(output: &monotelemetry_scopedb::ScopeDBSink) {
    ///     output.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        let _ = self.stop.try_send(());
        self.stop.closed().await;
    }
}

impl Sink for ScopeDBSink {
    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        drain.add(self, |shutdown| {
            if shutdown {
                Box::pin(self.shutdown())
            } else {
                Box::pin(self.flush())
            }
        });
    }

    fn emit(&self, mut row: Event) {
        for value in row.body.values_mut() {
            encode_integers(value);
        }
        if row.source.configured_fields().values().any(needs_encoding) {
            for value in row.source.configured_values_mut() {
                encode_integers(value);
            }
        }
        if let Err(error) = self.stream.try_send(&row) {
            report_rejection(error);
        }
    }
}

fn report_rejection(error: AppendTrySendError) {
    let reason = match error {
        AppendTrySendError::BufferFull => "dropped an event because the queue is full",
        AppendTrySendError::Closed => "dropped an event because the stream is closed",
        _ => "dropped an invalid or oversized event",
    };
    warn("ScopeDB", reason);
}

fn needs_encoding(value: &Json) -> bool {
    match value {
        Json::Number(n) => n.is_u64() && !n.is_i64(),
        Json::Array(values) => values.iter().any(needs_encoding),
        Json::Object(fields) => fields.values().any(needs_encoding),
        _ => false,
    }
}

fn encode_integers(value: &mut Json) {
    match value {
        Json::Number(n) if n.is_u64() && !n.is_i64() => *value = Json::String(n.to_string()),
        Json::Array(values) => {
            for item in values {
                encode_integers(item);
            }
        }
        Json::Object(fields) => {
            for field in fields.values_mut() {
                encode_integers(field);
            }
        }
        _ => {}
    }
}
