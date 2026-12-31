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
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use monotelemetry::__private::warn;
use monotelemetry::Event;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry::event::ValueRef;
use monotelemetry::sink::Drain;
pub use monotelemetry_batch::QueueConfig;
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
pub struct ScopeDBSink(Arc<Writer>);

struct Writer {
    owners: Arc<()>,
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
        Ok(Self(Arc::new(Writer {
            stream,
            stop,
            owners: Arc::new(()),
        })))
    }
}

impl Sink for ScopeDBSink {
    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        let writer = self.0.as_ref();
        drain.add_shared(&writer.owners, |shutdown| async move {
            if shutdown {
                let _ = writer.stop.try_send(());
                writer.stop.closed().await;
            } else if writer.stream.flush().await.is_err() {
                warn("ScopeDB", "flush failed");
            }
        });
    }

    fn emit(&self, mut row: Event) {
        for value in row.body.values_mut() {
            encode_integers(value);
        }
        let mut changes = Vec::new();
        for (key, value) in row.source.iter() {
            if needs_encoding(value) {
                let mut value = Json::from(value);
                encode_integers(&mut value);
                changes.push((key.to_owned(), value));
            }
        }
        for (key, value) in changes {
            row.source.insert(key, value);
        }
        if let Err(error) = self.0.stream.try_send(&row) {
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

fn needs_encoding(value: ValueRef<'_>) -> bool {
    match value {
        ValueRef::Number(n) => n.as_u64().is_some() && n.as_i64().is_none(),
        ValueRef::Array(a) => a.iter().any(needs_encoding),
        ValueRef::Object(o) => o.iter().any(|(_, v)| needs_encoding(v)),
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
