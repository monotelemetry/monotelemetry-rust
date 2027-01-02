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

use std::fmt;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use flume::Receiver;
use flume::RecvTimeoutError;
use flume::Sender;
use flume::TrySendError;
use monotelemetry::Event;
use monotelemetry::Sink;
use monotelemetry::event::Value;
use monotelemetry::sink::suppress;
use monotelemetry::sink::warn;

/// A bounded background writer. Clones share the queue and its lifecycle.
///
/// ```rust
/// use monotelemetry_batch::Batch;
/// let writer = Batch::new("Count", |events| {
///     println!("{}", events.len());
///     Ok(())
/// })?;
/// # Ok::<(), std::io::Error>(())
/// ```
#[derive(Clone)]
pub struct Batch {
    state: Arc<State>,
}

/// Limits a sink by event count and estimated bytes. Both limits must be positive.
///
/// ```rust
/// # use monotelemetry_batch::QueueConfig;
/// let limits = QueueConfig {
///     max_queue_size: 1024,
///     ..QueueConfig::default()
/// };
/// assert_eq!(limits.max_buffered_bytes, 16 * 1024 * 1024);
/// ```
#[derive(Clone, Copy, Debug)]
pub struct QueueConfig {
    /// Maximum number of entries waiting in the queue. Defaults to 8,192.
    pub max_queue_size: usize,
    /// Estimated byte budget for buffered events. Defaults to 16 MiB.
    pub max_buffered_bytes: usize,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            max_queue_size: 8192,
            max_buffered_bytes: 16 * 1024 * 1024,
        }
    }
}

impl QueueConfig {
    fn validate(self) -> io::Result<()> {
        if self.max_queue_size == 0 || self.max_buffered_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "queue limits must be positive",
            ));
        }
        Ok(())
    }
}

/// Queue and table setup shared by database sinks.
///
/// ```rust
/// # use monotelemetry_batch::{Batch, QueueConfig, SinkBuilder};
/// async fn start(builder: SinkBuilder<Batch>, limits: QueueConfig) -> std::io::Result<Batch> {
///     builder.queue(limits).auto_create_table(true).build().await
/// }
/// ```
pub struct SinkBuilder<S> {
    queue: QueueConfig,
    auto_create_table: bool,
    open: Box<dyn FnOnce(QueueConfig, bool) -> io::Result<S> + Send>,
}

impl<S: Sink> SinkBuilder<S> {
    /// Configures a sink factory with queue limits and a flag for creating a missing table.
    /// Applications use their database sink's `builder` method.
    ///
    /// ```rust
    /// use monotelemetry_batch::Batch;
    /// use monotelemetry_batch::SinkBuilder;
    /// let builder = SinkBuilder::new(|queue, _| Batch::with_queue("Count", queue, |_| Ok(())));
    /// ```
    pub fn new(open: impl FnOnce(QueueConfig, bool) -> io::Result<S> + Send + 'static) -> Self {
        Self {
            queue: QueueConfig::default(),
            auto_create_table: false,
            open: Box::new(open),
        }
    }

    /// Sets the queue limits. Both limits must be positive.
    ///
    /// ```rust
    /// # use monotelemetry_batch::{Batch, QueueConfig, SinkBuilder};
    /// # fn configure(builder: SinkBuilder<Batch>) {
    /// let builder = builder.queue(QueueConfig {
    ///     max_queue_size: 1024,
    ///     ..QueueConfig::default()
    /// });
    /// # }
    /// ```
    pub fn queue(mut self, queue: QueueConfig) -> Self {
        self.queue = queue;
        self
    }

    /// Creates a missing table during setup when enabled. Defaults to `false`.
    /// Existing tables are left unchanged. The database and schema must already exist.
    ///
    /// ```rust
    /// # use monotelemetry_batch::{Batch, SinkBuilder};
    /// # fn configure(builder: SinkBuilder<Batch>) {
    /// let builder = builder.auto_create_table(true);
    /// # }
    /// ```
    pub fn auto_create_table(mut self, enabled: bool) -> Self {
        self.auto_create_table = enabled;
        self
    }

    /// Opens the sink, returning configuration and table creation errors before accepting events.
    ///
    /// ```rust
    /// # use monotelemetry_batch::{Batch, SinkBuilder};
    /// # async fn open(builder: SinkBuilder<Batch>) -> std::io::Result<()> {
    /// let sink = builder.build().await?;
    /// sink.shutdown().await;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn build(self) -> io::Result<S> {
        self.queue.validate()?;
        if !self.auto_create_table {
            return (self.open)(self.queue, false);
        }
        let (send, receive) = flume::bounded(1);
        thread::Builder::new()
            .name("monotelemetry-table-setup".into())
            .spawn(move || {
                let result = suppress(|| (self.open)(self.queue, true));
                let _ = send.send(result);
            })?;
        receive
            .recv_async()
            .await
            .map_err(|_| io::Error::other("table setup stopped"))?
    }
}

#[derive(Debug)]
struct Diagnostic(String);

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Diagnostic {}

/// Creates a write failure whose reason can appear verbatim on standard error. Supply a safe
/// description without event data, credentials or driver messages.
///
/// ```rust
/// use monotelemetry_batch::write_error;
/// let error = write_error("table does not exist");
/// assert_eq!(error.kind(), std::io::ErrorKind::Other);
/// ```
pub fn write_error(reason: impl Into<String>) -> io::Error {
    io::Error::other(Diagnostic(reason.into()))
}

struct Queue {
    sender: Option<Sender<Message>>,
    buffered_bytes: usize,
}

struct State {
    queue: Mutex<Queue>,
    max_buffered_bytes: usize,
    name: &'static str,
    finished: Receiver<()>,
}

#[expect(
    clippy::large_enum_variant,
    reason = "Avoid boxing each row in the queue"
)]
enum Message {
    Row(Event, usize),
    Flush(Sender<()>),
    Stop,
}

impl Batch {
    /// Starts a worker with the default [`QueueConfig`]. The writer runs synchronously on that
    /// worker. Returns an error if the worker cannot start.
    ///
    /// ```rust
    /// use monotelemetry_batch::Batch;
    /// let output = Batch::new("Names", |events| {
    ///     for event in events {
    ///         println!("{}", event.name);
    ///     }
    ///     Ok(())
    /// })?;
    /// # Ok::<(), std::io::Error>(())
    /// ```
    pub fn new(
        name: &'static str,
        write: impl FnMut(&[Event]) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        Self::with_queue(name, QueueConfig::default(), write)
    }

    /// Starts a worker with explicit limits. Zero limits fail at setup. Oversized events and events
    /// that cannot fit are dropped with a diagnostic.
    ///
    /// ```rust
    /// use monotelemetry_batch::Batch;
    /// # use monotelemetry_batch::QueueConfig;
    /// let queue = QueueConfig {
    ///     max_queue_size: 512,
    ///     max_buffered_bytes: 1_048_576,
    /// };
    /// let output = Batch::with_queue("Console", queue, |events| {
    ///     println!("{} events", events.len());
    ///     Ok(())
    /// })?;
    /// # Ok::<(), std::io::Error>(())
    /// ```
    pub fn with_queue(
        name: &'static str,
        config: QueueConfig,
        write: impl FnMut(&[Event]) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        config.validate()?;
        let (tx, rx) = flume::bounded(config.max_queue_size);
        let (done, finished) = flume::bounded(0);
        let state = Arc::new(State {
            queue: Mutex::new(Queue {
                sender: Some(tx),
                buffered_bytes: 0,
            }),
            max_buffered_bytes: config.max_buffered_bytes,
            name,
            finished,
        });
        let weak = Arc::downgrade(&state);
        thread::Builder::new().name(name.into()).spawn(move || {
            suppress(|| {
                run(rx, name, weak, write);
                drop(done);
            });
        })?;
        Ok(Self { state })
    }

    /// Waits for pending writes and keeps the sink open.
    ///
    /// ```rust
    /// # use monotelemetry_batch::Batch;
    /// async fn checkpoint(sink: &Batch) {
    ///     sink.flush().await;
    /// }
    /// ```
    pub async fn flush(&self) {
        let queue = self.state.queue.lock().unwrap().sender.clone();
        let Some(queue) = queue else {
            let _ = self.state.finished.recv_async().await;
            return;
        };
        let (reply, result) = flume::bounded(1);
        if queue.into_send_async(Message::Flush(reply)).await.is_err()
            || result.recv_async().await.is_err()
        {
            if self.state.queue.lock().unwrap().sender.is_none() {
                let _ = self.state.finished.recv_async().await;
                return;
            }
            warn(
                self.state.name,
                "writer stopped before finishing pending writes",
                "",
            );
        }
    }

    /// Finishes pending writes and stops the worker for all clones. Finish producers first.
    /// If the wait is cancelled, call this again to wait for completion.
    ///
    /// ```rust
    /// # use monotelemetry_batch::Batch;
    /// async fn finish(sink: &Batch) {
    ///     sink.shutdown().await;
    /// }
    /// ```
    pub async fn shutdown(&self) {
        if let Some(sender) = self.state.queue.lock().unwrap().sender.take() {
            let _ = sender.try_send(Message::Stop);
        }
        let _ = self.state.finished.recv_async().await;
    }
}

fn estimated_size(event: &Event) -> usize {
    fn heap(value: &Value) -> usize {
        match value {
            Value::String(s) => s.as_str().len(),
            Value::Array(items) => size_of_val(&items[..]) + items.iter().map(heap).sum::<usize>(),
            Value::Object(fields) => fields
                .iter()
                .map(|(k, v)| size_of::<(String, Value)>() + k.len() + heap(v))
                .sum(),
            _ => 0,
        }
    }

    let mut bytes = size_of::<Event>() + event.name.len();
    for (key, value) in event.body.iter().chain(event.source.iter()) {
        bytes += size_of::<(String, Value)>() + key.len() + heap(value);
    }
    for (key, value) in event.context.iter() {
        bytes += key.len() + value.len() + size_of::<(String, String)>();
    }
    bytes
}

impl Sink for Batch {
    fn emit(&self, event: Event) {
        let bytes = estimated_size(&event);
        let limit = self.state.max_buffered_bytes;
        if bytes > limit {
            warn(
                self.state.name,
                "dropped an oversized event (byte limit)",
                "",
            );
            return;
        }
        let mut queue = self.state.queue.lock().unwrap();
        let message = match &queue.sender {
            None => "dropped an event because the sink is closed",
            Some(_) if queue.buffered_bytes > limit - bytes => {
                "dropped an event because the queue is full (byte limit)"
            }
            Some(sender) => match sender.try_send(Message::Row(event, bytes)) {
                Ok(()) => {
                    queue.buffered_bytes += bytes;
                    return;
                }
                Err(TrySendError::Full(_)) => {
                    "dropped an event because the queue is full (row limit)"
                }
                Err(TrySendError::Disconnected(_)) => "dropped an event because the writer stopped",
            },
        };
        drop(queue);
        warn(self.state.name, message, "");
    }
}

fn run(
    rx: Receiver<Message>,
    name: &str,
    state: Weak<State>,
    mut write: impl FnMut(&[Event]) -> io::Result<()>,
) {
    const ROWS: usize = 256;
    const INTERVAL: Duration = Duration::from_millis(200);
    let mut rows = Vec::with_capacity(ROWS);
    let mut buffered = 0;
    let mut deadline = Instant::now();
    loop {
        let next = if rows.is_empty()
            && state
                .upgrade()
                .is_none_or(|s| s.queue.lock().unwrap().sender.is_none())
        {
            rx.try_recv().map_err(|_| RecvTimeoutError::Disconnected)
        } else if rows.is_empty() {
            rx.recv().map_err(RecvTimeoutError::from)
        } else {
            rx.recv_deadline(deadline)
        };
        let closed = matches!(
            next,
            Ok(Message::Stop) | Err(RecvTimeoutError::Disconnected)
        );
        let barrier = match next {
            Ok(Message::Row(row, bytes)) => {
                buffered += bytes;
                if rows.is_empty() {
                    deadline = Instant::now() + INTERVAL;
                }
                rows.push(row);
                if rows.len() < ROWS && Instant::now() < deadline {
                    continue;
                }
                None
            }
            Ok(Message::Flush(reply)) => Some(reply),
            Err(_) | Ok(Message::Stop) => None,
        };
        if !rows.is_empty() {
            let result = write(&rows);
            if let Some(state) = state.upgrade() {
                state.queue.lock().unwrap().buffered_bytes -= buffered;
            }
            if let Err(error) = result {
                let reason = match error
                    .get_ref()
                    .and_then(|err| err.downcast_ref::<Diagnostic>())
                {
                    Some(diagnostic) => diagnostic.0.as_str(),
                    None => &error.kind().to_string(),
                };
                warn(
                    name,
                    format_args!("batch write failed ({reason})"),
                    format_args!(" [batch size: {}]", rows.len()),
                );
            }
            buffered = 0;
            rows.clear();
        }
        if closed {
            return;
        }
        if let Some(reply) = barrier {
            let _ = reply.try_send(());
        }
    }
}
