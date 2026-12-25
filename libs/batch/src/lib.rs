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
use monotelemetry::Baggage;
use monotelemetry::Event;
use monotelemetry::OwnedEvent;
use monotelemetry::Scope;
use monotelemetry::Sink;
use opentelemetry::Context;
use opentelemetry::trace::TraceContextExt as _;
use tokio::sync::oneshot;
use tokio::sync::watch;

#[derive(Clone)]
pub struct Batch(Arc<State>);

struct State {
    queue: Mutex<Option<Sender<Message>>>,
    dropped: Arc<AtomicU64>,
    finished: watch::Receiver<Option<io::Result<()>>>,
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
        let dropped = Arc::new(AtomicU64::new(0));
        let state = State {
            queue: Mutex::new(Some(tx)),
            dropped: dropped.clone(),
            finished,
        };
        thread::Builder::new()
            .name(thread_name.into())
            .spawn(move || {
                Scope::suppress(|| {
                    let result = run(rx, &dropped, write);
                    let _ = done.send(Some(result));
                });
            })?;
        Ok(Self(Arc::new(state)))
    }

    pub fn dropped(&self) -> u64 {
        self.0.dropped.load(Ordering::Relaxed)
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
}

impl Sink for Batch {
    fn emit(&self, event: &Event<'_>) {
        let mut row = event.to_owned();
        attach_trace(&mut row.context);
        let queue = self.0.queue.lock().unwrap();
        if let Some(queue) = &*queue
            && queue.try_send(Message::Row(row)).is_ok()
        {
            return;
        }
        self.0.dropped.fetch_add(1, Ordering::Relaxed);
    }
}

pub fn attach_trace(fields: &mut Baggage) {
    Context::map_current(|cx| {
        let span = cx.span();
        let id = span.span_context();
        if !id.is_valid() {
            return;
        }
        if fields.get("trace_id").is_none() {
            *fields = std::mem::take(fields).with("trace_id", id.trace_id());
        }
        if fields.get("span_id").is_none() {
            *fields = std::mem::take(fields).with("span_id", id.span_id());
        }
    });
}

fn run(
    rx: flume::Receiver<Message>,
    dropped: &AtomicU64,
    mut write: impl FnMut(&[OwnedEvent]) -> io::Result<()>,
) -> io::Result<()> {
    const ROWS: usize = 256;
    const INTERVAL: Duration = Duration::from_millis(200);
    let mut rows = Vec::with_capacity(ROWS);
    let mut deadline = Instant::now();
    let mut failure = None;
    let mut reported = 0;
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
            failure.get_or_insert(error);
        }
        rows.clear();
        let total = dropped.load(Ordering::Relaxed);
        if closed {
            return report(failure, total - reported);
        }
        if let Some(reply) = barrier {
            let result = report(failure.take(), total - reported);
            match reply.send(result) {
                Ok(()) => reported = total,
                Err(result) => failure = result.err(),
            }
        }
    }
}

fn report(failure: Option<io::Error>, dropped: u64) -> io::Result<()> {
    if let Some(error) = failure {
        return Err(error);
    }
    if dropped > 0 {
        return Err(io::Error::other(format!("dropped {dropped} events")));
    }
    Ok(())
}

fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "batch writer closed")
}
