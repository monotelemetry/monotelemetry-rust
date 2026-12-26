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
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use flume::RecvTimeoutError;
use flume::Sender;
use monotelemetry_core::__private::Drain;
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
    drops: Arc<Drops>,
    finished: watch::Receiver<Option<io::Result<()>>>,
}

#[derive(Default)]
struct Drops {
    rejected: AtomicU64,
    overflow: AtomicU64,
}

enum Message {
    Row(OwnedEvent),
    Flush(oneshot::Sender<io::Result<()>>),
}

impl Batch {
    pub fn new(
        thread_name: &'static str,
        write: impl FnMut(&[OwnedEvent]) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        let (tx, rx) = flume::bounded(2048);
        let (done, finished) = watch::channel(None);
        let drops = Arc::new(Drops::default());
        let state = State {
            queue: Mutex::new(Some(tx)),
            drops: drops.clone(),
            finished,
        };
        thread::Builder::new()
            .name(thread_name.into())
            .spawn(move || {
                Scope::suppress(|| {
                    let result = run(rx, thread_name, &drops, write);
                    let _ = done.send(Some(result));
                });
            })?;
        Ok(Self(Arc::new(state)))
    }

    pub async fn flush(&self) -> io::Result<()> {
        let queue = self.0.queue.lock().unwrap().clone().ok_or_else(closed)?;
        let (reply, result) = oneshot::channel();
        queue
            .into_send_async(Message::Flush(reply))
            .await
            .map_err(|_| closed())?;
        result.await.map_err(|_| closed())?
    }

    pub async fn shutdown(&self) -> io::Result<()> {
        self.0.queue.lock().unwrap().take();
        let mut finished = self.0.finished.clone();
        let result = finished
            .wait_for(Option::is_some)
            .await
            .map_err(|_| closed())?;
        match result.as_ref().unwrap() {
            Ok(()) => Ok(()),
            Err(error) => Err(io::Error::new(error.kind(), error.to_string())),
        }
    }

    pub fn emit_checked(&self, event: &Event<'_>, accepts: impl FnOnce(&OwnedEvent) -> bool) {
        let row = event.to_owned();
        if !accepts(&row) {
            self.0.drops.rejected.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let queue = self.0.queue.lock().unwrap();
        if let Some(queue) = &*queue
            && queue.try_send(Message::Row(row)).is_err()
        {
            self.0.drops.overflow.fetch_add(1, Ordering::Relaxed);
        }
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
    drops: &Drops,
    mut write: impl FnMut(&[OwnedEvent]) -> io::Result<()>,
) -> io::Result<()> {
    const ROWS: usize = 256;
    const INTERVAL: Duration = Duration::from_millis(200);
    let mut rows = Vec::with_capacity(ROWS);
    let mut deadline = Instant::now();
    let mut failure = None;
    let mut failed = 0;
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
            failed += rows.len();
            failure.get_or_insert(error);
        }
        rows.clear();
        if !closed && barrier.is_none() {
            continue;
        }
        let rejected = drops.rejected.load(Ordering::Relaxed);
        let overflow = drops.overflow.load(Ordering::Relaxed);
        let mut reasons = Vec::new();
        if rejected > 0 {
            reasons.push(format!("{rejected} invalid or oversized"));
        }
        if overflow > 0 {
            reasons.push(format!("{overflow} dropped because the queue was full"));
        }
        if let Some(error) = &failure {
            reasons.push(format!("unconfirmed writes: {failed} ({error})"));
        }
        let result = if reasons.is_empty() {
            Ok(())
        } else {
            let kind = match &failure {
                Some(error) => error.kind(),
                None if rejected > 0 => io::ErrorKind::InvalidData,
                None => io::ErrorKind::WouldBlock,
            };
            Err(io::Error::new(
                kind,
                format!("{name}: {}", reasons.join(", ")),
            ))
        };
        let Some(reply) = barrier else {
            return result;
        };
        if reply.send(result).is_ok() {
            failure = None;
            failed = 0;
            drops.rejected.fetch_sub(rejected, Ordering::Relaxed);
            drops.overflow.fetch_sub(overflow, Ordering::Relaxed);
        }
    }
}

fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "batch writer closed")
}
