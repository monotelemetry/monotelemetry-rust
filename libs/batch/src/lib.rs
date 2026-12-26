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
use std::sync::Mutex;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use flume::RecvTimeoutError;
use flume::Sender;
use flume::TrySendError;
use monotelemetry_core::__private::warn;
use monotelemetry_core::Drain;
use monotelemetry_core::Event;
use monotelemetry_core::OwnedEvent;
use monotelemetry_core::Scope;
use monotelemetry_core::Sink;
use tokio::sync::oneshot;
use tokio::sync::watch;

#[derive(Clone)]
pub struct Batch(Arc<State>);

struct State {
    queue: Mutex<Option<Sender<Message>>>,
    name: &'static str,
    finished: watch::Receiver<()>,
}

enum Message {
    Row(OwnedEvent),
    Flush(oneshot::Sender<()>),
}

impl Batch {
    pub fn new(
        name: &'static str,
        write: impl FnMut(&[OwnedEvent]) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        let (tx, rx) = flume::bounded(2048);
        let (done, finished) = watch::channel(());
        let state = State {
            queue: Mutex::new(Some(tx)),
            name,
            finished,
        };
        thread::Builder::new().name(name.into()).spawn(move || {
            Scope::suppress(|| {
                run(rx, name, write);
                drop(done);
            });
        })?;
        Ok(Self(Arc::new(state)))
    }

    pub async fn flush(&self) {
        let queue = self.0.queue.lock().unwrap().clone();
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
        self.0.queue.lock().unwrap().take();
        let _ = self.0.finished.clone().changed().await;
    }

    pub fn emit_checked(&self, event: &Event<'_>, accepts: impl FnOnce(&OwnedEvent) -> bool) {
        let row = event.to_owned();
        if !accepts(&row) {
            warn(self.0.name, "dropped an invalid or oversized event");
            return;
        }
        let queue = self.0.queue.lock().unwrap();
        let message = match queue.as_ref() {
            Some(sender) => match sender.try_send(Message::Row(row)) {
                Ok(()) => return,
                Err(TrySendError::Full(_)) => "dropped an event because the queue is full",
                Err(TrySendError::Disconnected(_)) => "dropped an event because the writer stopped",
            },
            None => "dropped an event because the sink is closed",
        };
        drop(queue);
        warn(self.0.name, message);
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

    fn emit(&self, event: &Event<'_>) {
        self.emit_checked(event, |_| true);
    }
}

fn run(
    rx: flume::Receiver<Message>,
    name: &str,
    mut write: impl FnMut(&[OwnedEvent]) -> io::Result<()>,
) {
    const ROWS: usize = 256;
    const INTERVAL: Duration = Duration::from_millis(200);
    let mut rows = Vec::with_capacity(ROWS);
    let mut deadline = Instant::now();
    loop {
        let next = if rows.is_empty() {
            rx.recv().map_err(RecvTimeoutError::from)
        } else {
            rx.recv_deadline(deadline)
        };
        let closed = matches!(next, Err(RecvTimeoutError::Disconnected));
        let barrier = match next {
            Ok(Message::Row(row)) => {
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
        if !rows.is_empty()
            && let Err(error) = write(&rows)
        {
            warn(name, format_args!("batch write failed ({error})"));
        }
        rows.clear();
        if closed {
            return;
        }
        if let Some(reply) = barrier {
            let _ = reply.send(());
        }
    }
}
