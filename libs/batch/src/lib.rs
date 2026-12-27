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

use std::fmt;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use flume::RecvTimeoutError;
use flume::Sender;
use flume::TrySendError;
use monotelemetry_core::__private::warn;
use monotelemetry_core::__private::warn_with_detail;
use monotelemetry_core::Drain;
use monotelemetry_core::Event;
use monotelemetry_core::Scope;
use monotelemetry_core::Sink;
use tokio::sync::oneshot;
use tokio::sync::watch;

#[derive(Clone)]
pub struct Batch(Arc<State>);

#[derive(Clone, Copy, Debug)]
pub struct QueueConfig {
    pub max_queue_size: usize,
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

#[derive(Debug)]
struct Diagnostic(String);

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Diagnostic {}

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
    finished: watch::Receiver<()>,
}

#[expect(
    clippy::large_enum_variant,
    reason = "Avoid boxing each row in the queue"
)]
enum Message {
    Row(Event, usize),
    Flush(oneshot::Sender<()>),
}

impl Batch {
    pub fn new(
        name: &'static str,
        write: impl FnMut(&[Event]) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        Self::with_queue(name, QueueConfig::default(), write)
    }

    pub fn with_queue(
        name: &'static str,
        config: QueueConfig,
        write: impl FnMut(&[Event]) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        if config.max_queue_size == 0 || config.max_buffered_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "queue limits must be positive",
            ));
        }
        let (tx, rx) = flume::bounded(config.max_queue_size);
        let (done, finished) = watch::channel(());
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
            Scope::suppress(|| {
                run(rx, name, weak, write);
                drop(done);
            });
        })?;
        Ok(Self(state))
    }

    pub async fn flush(&self) {
        let queue = self.0.queue.lock().unwrap().sender.clone();
        let Some(queue) = queue else { return };
        let (reply, result) = oneshot::channel();
        if queue.into_send_async(Message::Flush(reply)).await.is_err() || result.await.is_err() {
            warn(
                self.0.name,
                "writer stopped before finishing pending writes",
            );
        }
    }

    pub async fn shutdown(&self) {
        self.0.queue.lock().unwrap().sender.take();
        let _ = self.0.finished.clone().changed().await;
    }
}

impl Sink for Batch {
    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        drain.add(self.0.as_ref(), |shutdown| {
            if shutdown {
                Box::pin(self.shutdown())
            } else {
                Box::pin(self.flush())
            }
        });
    }

    fn emit(&self, event: Event) {
        let bytes = event.estimated_size();
        let limit = self.0.max_buffered_bytes;
        if bytes > limit {
            warn(self.0.name, "dropped an oversized event (byte limit)");
            return;
        }
        let mut queue = self.0.queue.lock().unwrap();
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
        warn(self.0.name, message);
    }
}

fn run(
    rx: flume::Receiver<Message>,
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
        let next = if rows.is_empty() {
            rx.recv().map_err(RecvTimeoutError::from)
        } else {
            rx.recv_deadline(deadline)
        };
        let closed = matches!(next, Err(RecvTimeoutError::Disconnected));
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
            Err(_) => None,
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
                warn_with_detail(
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
            let _ = reply.send(());
        }
    }
}
