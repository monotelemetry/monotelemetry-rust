use std::fmt;
use std::future::Future as _;
use std::io::Write;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;
use std::time::Instant;

use daymark::Attributes;
use daymark::Context;
use daymark::Event;
use daymark::Sink;
use reqwest::Client;
use reqwest::ClientBuilder;
use reqwest::redirect;
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

use crate::config::ErrorHandler;
use crate::config::OtlpError;
use crate::config::OtlpSinkConfig;
use crate::config::OtlpStats;
use crate::config::build_header_map;
use crate::config::parse_otlp_logs_url;
use crate::config::validate_endpoint;
use crate::encode;
use crate::encode::attributes_queue_bytes;
use crate::encode::encode_resource;
use crate::encode::resource_len;
use crate::encode::same_otlp_resource;
use crate::encode::sanitize_diagnostic_snippet;
use crate::frame::BufferPool;
use crate::frame::POOL_INIT_CAP;
use crate::frame::capture_event_frame;
use crate::proto;
use crate::queue::EventQueue;
use crate::queue::QueuedEvent;
use crate::queue::REJECT_ALL;
use crate::queue::may_admit;
use crate::transport::LogsEndpoint;
use crate::transport::SendOutcome;
use crate::transport::TransportContext;
use crate::transport::send_batch;

const ERROR_LOG_INTERVAL: Duration = Duration::from_secs(30);
const COMMAND_CHANNEL_CAPACITY: usize = 64;
const MAX_PENDING_ERRORS: usize = 16;
const MIN_ENTRY_BYTES: usize = std::mem::size_of::<QueuedEvent>();

struct ErrorLogState {
    last_logged_at: Option<Instant>,
    suppressed: u64,
}

impl ErrorLogState {
    const fn new() -> Self {
        Self {
            last_logged_at: None,
            suppressed: 0,
        }
    }

    fn check_emit(&mut self, now: Instant, interval: Duration) -> Option<u64> {
        if self
            .last_logged_at
            .is_none_or(|prev| now.saturating_duration_since(prev) >= interval)
        {
            self.last_logged_at = Some(now);
            Some(std::mem::replace(&mut self.suppressed, 0))
        } else {
            self.suppressed = self.suppressed.saturating_add(1);
            None
        }
    }
}

fn write_diagnostic_to(mut out: impl Write, message: &str, suppressed: u64) {
    if suppressed > 0 {
        let _ = writeln!(
            out,
            "daymark-otel: {message} (suppressed {suppressed} similar error(s))"
        );
    } else {
        let _ = writeln!(out, "daymark-otel: {message}");
    }
}

fn run_isolated_callback(op: impl FnOnce()) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(op))
        && let Err(drop_payload) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)))
    {
        std::mem::forget(drop_payload);
    }
}

fn check_instant_range(duration: Duration, field: &str) -> Result<(), OtlpError> {
    if Instant::now().checked_add(duration).is_none() {
        return Err(OtlpError::new(format!(
            "{field} exceeds representable Instant range"
        )));
    }
    Ok(())
}

enum Command {
    Flush {
        target_seq: u64,
        reply: oneshot::Sender<bool>,
    },
}

struct QueueState {
    queue: EventQueue,
    closed: bool,
    abandoned_on_shutdown: bool,
    enqueued_seq: u64,
    batch_notified: bool,
}

struct SinkInner {
    client: Client,
    endpoint: LogsEndpoint,
    default_resource_attrs: Vec<(String, String)>,
    max_retries: usize,
    push_interval: Duration,
    max_single_event_bytes: usize,
    max_batch_bytes: usize,
    max_batch_events: usize,
    shutdown_drain_timeout: Duration,
    on_error: Option<ErrorHandler>,
    error_log_state: Mutex<ErrorLogState>,
    pending_errors: Mutex<Vec<String>>,
    buffer_pool: BufferPool,
    queue_state: Mutex<QueueState>,
    queued_events: AtomicUsize,
    queued_bytes: AtomicUsize,
    in_flight_events: AtomicUsize,
    dropped: AtomicU64,
    delivered: AtomicU64,
    closed_fast: AtomicBool,
    reject_below_priority: AtomicU8,
    shutdown_deadline: OnceLock<Instant>,
    worker_abort: OnceLock<tokio::task::AbortHandle>,
    cmd_tx: mpsc::Sender<Command>,
    batch_notify: Notify,
    shutdown_tx: watch::Sender<bool>,
    worker_done_tx: watch::Sender<Option<bool>>,
}

impl SinkInner {
    fn lock_queue(&self) -> MutexGuard<'_, QueueState> {
        self.queue_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn push_error(&self, message: String) {
        let should_notify = {
            let mut pending = self
                .pending_errors
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if pending.len() < MAX_PENDING_ERRORS {
                pending.push(message);
                true
            } else {
                false
            }
        };
        if should_notify {
            self.batch_notify.notify_one();
        }
    }

    fn take_errors(&self) -> Vec<String> {
        let mut pending = self
            .pending_errors
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *pending)
    }

    fn has_errors(&self) -> bool {
        !self
            .pending_errors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    fn spawn_error(self: &Arc<Self>, message: String) -> tokio::task::JoinHandle<()> {
        let inner = self.clone();
        tokio::task::spawn_blocking(move || inner.report_error(&message))
    }

    fn report_error(&self, message: &str) {
        if let Some(handler) = &self.on_error {
            Context::default().run(|| run_isolated_callback(|| handler(message)));
            return;
        }
        let emit_suppressed = self
            .error_log_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .check_emit(Instant::now(), ERROR_LOG_INTERVAL);
        if let Some(suppressed) = emit_suppressed {
            write_diagnostic_to(std::io::stderr().lock(), message, suppressed);
        }
    }

    fn ensure_shutdown_deadline(&self) {
        if self.shutdown_deadline.get().is_none()
            && let Some(deadline) = Instant::now().checked_add(self.shutdown_drain_timeout)
        {
            let _ = self.shutdown_deadline.set(deadline);
        }
    }

    fn remaining_shutdown_budget(&self) -> Option<Duration> {
        self.shutdown_deadline
            .get()
            .map(|dl| dl.saturating_duration_since(Instant::now()))
    }

    fn is_shutdown_expired(&self) -> bool {
        self.remaining_shutdown_budget()
            .is_some_and(|rem| rem.is_zero())
    }

    fn mark_closed_and_abandon(&self) {
        let (abandoned, lanes) = {
            let mut state = self.lock_queue();
            state.closed = true;
            self.closed_fast.store(true, Ordering::Release);
            self.reject_below_priority
                .store(REJECT_ALL, Ordering::Release);
            let taken = state.queue.take_all();
            if taken.0 > 0 {
                state.abandoned_on_shutdown = true;
            }
            self.queued_events.store(0, Ordering::Relaxed);
            self.queued_bytes.store(0, Ordering::Relaxed);
            taken
        };
        drop(lanes);
        if abandoned > 0 {
            self.dropped.fetch_add(abandoned as u64, Ordering::Relaxed);
        }
    }

    fn begin_shutdown(&self) {
        let abandoned = {
            let mut state = self.lock_queue();
            if state.closed {
                return;
            }
            state.closed = true;
            self.ensure_shutdown_deadline();
            self.closed_fast.store(true, Ordering::Release);
            let taken = if self.shutdown_drain_timeout.is_zero() {
                self.reject_below_priority
                    .store(REJECT_ALL, Ordering::Release);
                self.queued_events.store(0, Ordering::Relaxed);
                self.queued_bytes.store(0, Ordering::Relaxed);
                let taken = state.queue.take_all();
                if taken.0 > 0 {
                    state.abandoned_on_shutdown = true;
                }
                Some(taken)
            } else {
                None
            };
            let _ = self.shutdown_tx.send_replace(true);
            taken
        };
        if let Some((count, lanes)) = abandoned {
            drop(lanes);
            if count > 0 {
                self.dropped.fetch_add(count as u64, Ordering::Relaxed);
            }
        }
        self.batch_notify.notify_one();
    }

    fn claim_in_flight(&self, count: usize) -> usize {
        if count == 0 {
            return 0;
        }
        let mut current = self.in_flight_events.load(Ordering::Acquire);
        loop {
            let claimed = current.min(count);
            match self.in_flight_events.compare_exchange_weak(
                current,
                current - claimed,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return claimed,
                Err(actual) => current = actual,
            }
        }
    }

    fn mark_worker_done_if_unset(&self, drained: bool) {
        self.worker_done_tx.send_if_modified(|done| {
            if done.is_none() {
                *done = Some(drained);
                true
            } else {
                false
            }
        });
    }

    async fn wait_worker_done(&self) -> bool {
        let mut done_rx = self.worker_done_tx.subscribe();
        done_rx
            .wait_for(|done| done.is_some())
            .await
            .ok()
            .and_then(|done| *done)
            .unwrap_or(false)
    }

    async fn flush(&self) -> bool {
        let target_seq = {
            let state = self.lock_queue();
            (!state.closed).then_some(state.enqueued_seq)
        };
        let Some(target_seq) = target_seq else {
            return self.wait_worker_done().await;
        };
        if target_seq == 0 {
            return true;
        }
        let (reply, mut reply_rx) = oneshot::channel();
        let sent = {
            let mut send_fut =
                std::pin::pin!(self.cmd_tx.send(Command::Flush { target_seq, reply }));
            let mut done_fut = std::pin::pin!(self.wait_worker_done());
            std::future::poll_fn(|cx| {
                if let Poll::Ready(res) = send_fut.as_mut().poll(cx) {
                    return Poll::Ready(Ok(res.is_ok()));
                }
                if let Poll::Ready(done) = done_fut.as_mut().poll(cx) {
                    return Poll::Ready(Err(done));
                }
                Poll::Pending
            })
            .await
        };
        match sent {
            Ok(true) => {}
            Ok(false) => return self.wait_worker_done().await,
            Err(done) => return done,
        }
        let mut done_fut = std::pin::pin!(self.wait_worker_done());
        match std::future::poll_fn(|cx| {
            if let Poll::Ready(res) = Pin::new(&mut reply_rx).poll(cx) {
                return Poll::Ready(Ok(res));
            }
            if let Poll::Ready(done) = done_fut.as_mut().poll(cx) {
                return Poll::Ready(Err(done));
            }
            Poll::Pending
        })
        .await
        {
            Ok(Ok(flushed)) => flushed,
            Ok(Err(_)) => self.wait_worker_done().await,
            Err(done) => done,
        }
    }
}

struct SinkHandle {
    inner: Arc<SinkInner>,
}

impl Drop for SinkHandle {
    fn drop(&mut self) {
        self.inner.begin_shutdown();
    }
}

#[derive(Clone)]
pub struct OtlpSink {
    handle: Arc<SinkHandle>,
}

impl fmt::Debug for OtlpSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let stats = self.stats();
        f.debug_struct("OtlpSink")
            .field("endpoint", &self.handle.inner.endpoint.redacted_url)
            .field("delivered", &stats.delivered)
            .field("dropped", &stats.dropped)
            .field("queued_events", &stats.queued_events)
            .field("queued_bytes", &stats.queued_bytes)
            .finish()
    }
}

impl OtlpSink {
    pub fn from_env() -> Result<Self, OtlpError> {
        Self::spawn(OtlpSinkConfig::from_env()?)
    }

    pub fn spawn(config: OtlpSinkConfig) -> Result<Self, OtlpError> {
        let handle = tokio::runtime::Handle::try_current().map_err(|err| {
            OtlpError::new(format!("OtlpSink::spawn requires a Tokio runtime: {err}"))
        })?;
        Self::spawn_on(&handle, config)
    }

    pub fn spawn_on(
        handle: &tokio::runtime::Handle,
        config: OtlpSinkConfig,
    ) -> Result<Self, OtlpError> {
        let normalized = validate_endpoint(&config.endpoint).map_err(OtlpError::new)?;
        let logs_url = if config.verbatim_endpoint {
            normalized
        } else {
            parse_otlp_logs_url(&normalized)
        };
        let logs_headers = build_header_map(&config.headers).map_err(OtlpError::new)?;
        let logs_timeout = config.request_timeout.max(Duration::from_millis(1));
        let push_interval = config.push_interval.max(Duration::from_millis(50));
        check_instant_range(logs_timeout, "request_timeout")?;
        check_instant_range(push_interval, "push_interval")?;
        check_instant_range(config.shutdown_drain_timeout, "shutdown_drain_timeout")?;

        let custom_client = config.client.is_some();
        let endpoint = LogsEndpoint::new(
            logs_url,
            logs_headers,
            config.compression,
            logs_timeout,
            !custom_client || config.explicit_request_timeout,
        );
        let client = match config.client {
            Some(client) => client,
            None => ClientBuilder::new()
                .redirect(redirect::Policy::none())
                .build()
                .map_err(|err| {
                    OtlpError::new(format!("failed to build daymark-otel HTTP client: {err}"))
                })?,
        };

        let queue = EventQueue::new(
            config.max_queue_events.max(1),
            config.max_queue_bytes.max(1),
        );
        let initial_reject = queue.reject_below_priority(MIN_ENTRY_BYTES);
        let (cmd_tx, cmd_rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (worker_done_tx, _) = watch::channel(None);

        let inner = Arc::new(SinkInner {
            client,
            endpoint,
            default_resource_attrs: config.default_resource_attrs,
            max_retries: config.max_retries,
            push_interval,
            max_single_event_bytes: config.max_single_event_bytes.max(1),
            max_batch_bytes: config.max_batch_bytes.max(1),
            max_batch_events: config.max_batch_events.max(1),
            shutdown_drain_timeout: config.shutdown_drain_timeout,
            on_error: config.on_error,
            error_log_state: Mutex::new(ErrorLogState::new()),
            pending_errors: Mutex::new(Vec::new()),
            buffer_pool: BufferPool::new(),
            queue_state: Mutex::new(QueueState {
                queue,
                closed: false,
                abandoned_on_shutdown: false,
                enqueued_seq: 0,
                batch_notified: false,
            }),
            queued_events: AtomicUsize::new(0),
            queued_bytes: AtomicUsize::new(0),
            in_flight_events: AtomicUsize::new(0),
            dropped: AtomicU64::new(0),
            delivered: AtomicU64::new(0),
            closed_fast: AtomicBool::new(false),
            reject_below_priority: AtomicU8::new(initial_reject),
            shutdown_deadline: OnceLock::new(),
            worker_abort: OnceLock::new(),
            cmd_tx,
            batch_notify: Notify::new(),
            shutdown_tx,
            worker_done_tx,
        });

        let done_guard = WorkerDoneGuard(inner.clone());
        let join_handle = handle.spawn(Context::default().bind(worker_loop(
            inner.clone(),
            done_guard,
            cmd_rx,
            shutdown_rx,
        )));
        let _ = inner.worker_abort.set(join_handle.abort_handle());
        Ok(Self {
            handle: Arc::new(SinkHandle { inner }),
        })
    }

    pub fn stats(&self) -> OtlpStats {
        let inner = &self.handle.inner;
        OtlpStats {
            delivered: inner.delivered.load(Ordering::Relaxed),
            dropped: inner.dropped.load(Ordering::Relaxed),
            queued_events: inner.queued_events.load(Ordering::Relaxed),
            queued_bytes: inner.queued_bytes.load(Ordering::Relaxed),
        }
    }

    pub async fn flush(&self) -> bool {
        self.handle.inner.flush().await
    }

    pub async fn flush_timeout(&self, timeout: Duration) -> bool {
        tokio::time::timeout(timeout, self.handle.inner.flush())
            .await
            .unwrap_or(false)
    }

    pub async fn shutdown(&self) {
        let inner = &self.handle.inner;
        inner.begin_shutdown();
        if inner.worker_done_tx.borrow().is_some() {
            return;
        }
        let wait_budget = inner
            .remaining_shutdown_budget()
            .unwrap_or(inner.shutdown_drain_timeout)
            .saturating_add(Duration::from_millis(20));
        if tokio::time::timeout(wait_budget, inner.wait_worker_done())
            .await
            .is_err()
        {
            inner.mark_closed_and_abandon();
            if let Some(abort) = inner.worker_abort.get() {
                abort.abort();
            }
            let abandoned_in_flight = inner.in_flight_events.swap(0, Ordering::AcqRel);
            if abandoned_in_flight > 0 {
                inner
                    .dropped
                    .fetch_add(abandoned_in_flight as u64, Ordering::Relaxed);
            }
            inner.mark_worker_done_if_unset(false);
        }
    }
}

impl Sink for OtlpSink {
    fn emit(&self, event: &Event<'_>) {
        let inner = &self.handle.inner;
        if inner.closed_fast.load(Ordering::Acquire)
            || !may_admit(
                event.body,
                inner.reject_below_priority.load(Ordering::Acquire),
            )
        {
            inner.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }

        let res_len = resource_len(event.resource, &inner.default_resource_attrs);
        let mut frame = inner.buffer_pool.checkout();
        let (record_len, severity) = match capture_event_frame(
            event,
            &mut frame,
            res_len,
            inner.max_single_event_bytes,
            inner.max_batch_bytes,
        ) {
            Ok(captured) => captured,
            Err(error) => {
                inner.buffer_pool.recycle(frame);
                inner.dropped.fetch_add(1, Ordering::Relaxed);
                inner.push_error(format!(
                    "OTLP record '{}' {error} (event={} bytes, batch={} bytes)",
                    sanitize_diagnostic_snippet(event.name, 128),
                    inner.max_single_event_bytes,
                    inner.max_batch_bytes,
                ));
                return;
            }
        };
        if frame.capacity() > frame.len().saturating_mul(2).max(POOL_INIT_CAP) {
            frame.shrink_to(frame.len().max(POOL_INIT_CAP));
        }

        let resource = event.resource.clone();
        let context = event.context.clone();
        let queue_bytes = MIN_ENTRY_BYTES
            .saturating_add(frame.capacity())
            .saturating_add(attributes_queue_bytes(&resource))
            .saturating_add(attributes_queue_bytes(&context));

        let mut evicted = Vec::new();
        let rejected;
        let should_notify = {
            let mut state = inner.lock_queue();
            if state.closed {
                drop(state);
                inner.buffer_pool.recycle(frame);
                drop(resource);
                drop(context);
                inner.dropped.fetch_add(1, Ordering::Relaxed);
                return;
            }
            let was_empty = state.queue.is_empty();
            let seq = state.enqueued_seq + 1;
            let (push_res, dropped) = state.queue.push(
                QueuedEvent {
                    seq,
                    queue_bytes,
                    record_len,
                    res_len,
                    ts: event.ts,
                    severity,
                    resource,
                    context,
                    frame,
                },
                &mut evicted,
            );
            let inserted = push_res.is_ok();
            if inserted {
                state.enqueued_seq = seq;
            }
            rejected = push_res.err();
            inner
                .queued_events
                .store(state.queue.len(), Ordering::Relaxed);
            inner
                .queued_bytes
                .store(state.queue.bytes(), Ordering::Relaxed);
            inner.reject_below_priority.store(
                state.queue.reject_below_priority(MIN_ENTRY_BYTES),
                Ordering::Release,
            );
            if dropped > 0 {
                inner.dropped.fetch_add(dropped, Ordering::Relaxed);
            }
            let full_batch = state.queue.len() >= inner.max_batch_events
                || state.queue.estimated_batch_bytes() >= inner.max_batch_bytes;
            let notify = inserted && (was_empty || (!state.batch_notified && full_batch));
            if inserted && full_batch {
                state.batch_notified = true;
            }
            notify
        };
        if let Some(rej) = rejected {
            inner.buffer_pool.recycle(rej.frame);
        }
        for ev in evicted {
            inner.buffer_pool.recycle(ev.frame);
        }
        if should_notify {
            inner.batch_notify.notify_one();
        }
    }
}

struct WorkerDoneGuard(Arc<SinkInner>);

impl Drop for WorkerDoneGuard {
    fn drop(&mut self) {
        self.0.mark_closed_and_abandon();
        self.0.mark_worker_done_if_unset(false);
    }
}

fn drain_flush_commands(
    cmd_rx: &mut mpsc::Receiver<Command>,
    pending: &mut Vec<(u64, oneshot::Sender<bool>)>,
) {
    while let Ok(Command::Flush { target_seq, reply }) = cmd_rx.try_recv() {
        pending.push((target_seq, reply));
    }
}

fn resolve_flushes(
    pending: &mut Vec<(u64, oneshot::Sender<bool>)>,
    front_seq: Option<u64>,
    ok: bool,
) {
    let mut i = 0;
    while i < pending.len() {
        if pending[i].1.is_closed() {
            pending.swap_remove(i);
        } else if front_seq.is_none_or(|fseq| pending[i].0 < fseq) {
            let (_, tx) = pending.swap_remove(i);
            let _ = tx.send(ok);
        } else {
            i += 1;
        }
    }
}

async fn wait_for_wakeup(
    shutdown_rx: &mut watch::Receiver<bool>,
    cmd_rx: &mut mpsc::Receiver<Command>,
    mut batch_fut: Pin<&mut tokio::sync::futures::Notified<'_>>,
    next_flush: Option<tokio::time::Instant>,
) -> Option<Command> {
    let mut shutdown_fut = std::pin::pin!(shutdown_rx.wait_for(|closed| *closed));
    let mut cmd_fut = std::pin::pin!(cmd_rx.recv());
    let mut sleep_fut = std::pin::pin!(async {
        match next_flush {
            Some(dl) => tokio::time::sleep_until(dl).await,
            None => std::future::pending::<()>().await,
        }
    });

    std::future::poll_fn(|cx| {
        if shutdown_fut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        if let Poll::Ready(cmd) = cmd_fut.as_mut().poll(cx) {
            return Poll::Ready(cmd);
        }
        if batch_fut.as_mut().poll(cx).is_ready() || sleep_fut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

async fn worker_loop(
    inner: Arc<SinkInner>,
    done_guard: WorkerDoneGuard,
    mut cmd_rx: mpsc::Receiver<Command>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let _done_guard = done_guard;
    let mut pending_flushes: Vec<(u64, oneshot::Sender<bool>)> = Vec::new();
    let mut next_flush: Option<tokio::time::Instant> = None;
    let mut batch_ready = false;
    let mut any_cancelled = false;

    loop {
        if !*shutdown_rx.borrow() {
            for err_msg in inner.take_errors() {
                report_error_async(&inner, err_msg, &mut shutdown_rx).await;
            }
        }
        drain_flush_commands(&mut cmd_rx, &mut pending_flushes);
        let (front_seq, batch_notified, abandoned) = {
            let state = inner.lock_queue();
            (
                state.queue.front().map(|e| e.seq),
                state.batch_notified && !state.queue.is_empty(),
                state.abandoned_on_shutdown,
            )
        };
        if abandoned {
            any_cancelled = true;
        }
        resolve_flushes(&mut pending_flushes, front_seq, !any_cancelled);

        if *shutdown_rx.borrow() {
            let drained = drain_for_shutdown(
                &inner,
                &mut shutdown_rx,
                &mut cmd_rx,
                &mut pending_flushes,
                any_cancelled,
            )
            .await;
            inner.mark_worker_done_if_unset(drained);
            return;
        }

        if let Some(fseq) = front_seq {
            let now = tokio::time::Instant::now();
            let deadline = *next_flush.get_or_insert_with(|| now + inner.push_interval);
            let flush_needed = pending_flushes.iter().any(|&(target, _)| target >= fseq);
            let periodic_due = now >= deadline;

            if flush_needed || batch_ready || batch_notified || periodic_due {
                batch_ready = false;
                let outcome = flush_once(&inner, true, &mut shutdown_rx).await;
                if outcome.cancelled {
                    any_cancelled = true;
                }
                if (periodic_due && !flush_needed && !batch_notified && outcome.has_more)
                    || outcome.has_full_batch
                {
                    batch_ready = true;
                }
                next_flush = outcome
                    .has_more
                    .then(|| tokio::time::Instant::now() + inner.push_interval);
                continue;
            }
        } else {
            next_flush = None;
            batch_ready = false;
        }

        let mut batch_fut = std::pin::pin!(inner.batch_notify.notified());
        batch_fut.as_mut().enable();
        if inner.has_errors() {
            continue;
        }
        {
            let state = inner.lock_queue();
            if *shutdown_rx.borrow()
                || (!state.queue.is_empty()
                    && (state.batch_notified
                        || next_flush.is_none_or(|dl| tokio::time::Instant::now() >= dl)))
            {
                continue;
            }
        }

        if let Some(Command::Flush { target_seq, reply }) =
            wait_for_wakeup(&mut shutdown_rx, &mut cmd_rx, batch_fut, next_flush).await
        {
            pending_flushes.push((target_seq, reply));
        }
    }
}

async fn drain_for_shutdown(
    inner: &Arc<SinkInner>,
    shutdown_rx: &mut watch::Receiver<bool>,
    cmd_rx: &mut mpsc::Receiver<Command>,
    pending_flushes: &mut Vec<(u64, oneshot::Sender<bool>)>,
    mut any_cancelled: bool,
) -> bool {
    inner.ensure_shutdown_deadline();
    loop {
        drain_flush_commands(cmd_rx, pending_flushes);
        let (front_seq, abandoned) = {
            let state = inner.lock_queue();
            (
                state.queue.front().map(|e| e.seq),
                state.abandoned_on_shutdown,
            )
        };
        if abandoned {
            any_cancelled = true;
        }
        resolve_flushes(pending_flushes, front_seq, !any_cancelled);

        if front_seq.is_none() {
            break;
        }
        if inner.is_shutdown_expired() || flush_once(inner, false, shutdown_rx).await.cancelled {
            any_cancelled = true;
            inner.mark_closed_and_abandon();
            break;
        }
    }

    for message in inner.take_errors() {
        let Some(remaining) = inner.remaining_shutdown_budget() else {
            break;
        };
        if remaining.is_zero() {
            break;
        }
        let _ = tokio::time::timeout(remaining, inner.spawn_error(message)).await;
    }

    cmd_rx.close();
    while let Ok(Command::Flush { reply, .. }) = cmd_rx.try_recv() {
        let _ = reply.send(!any_cancelled);
    }
    for (_, reply) in pending_flushes.drain(..) {
        let _ = reply.send(!any_cancelled);
    }
    !any_cancelled
}

struct FlushOutcome {
    has_more: bool,
    has_full_batch: bool,
    cancelled: bool,
}

async fn flush_once(
    inner: &Arc<SinkInner>,
    allow_retry: bool,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> FlushOutcome {
    let (entries, has_more, has_full_batch) = {
        let mut state = inner.lock_queue();
        if state.queue.is_empty() {
            state.batch_notified = false;
            return FlushOutcome {
                has_more: false,
                has_full_batch: false,
                cancelled: false,
            };
        }
        let entries = state
            .queue
            .pop_batch(inner.max_batch_events, inner.max_batch_bytes);
        inner
            .in_flight_events
            .fetch_add(entries.len(), Ordering::AcqRel);
        let has_more = !state.queue.is_empty();
        let has_full_batch = state.queue.len() >= inner.max_batch_events
            || state.queue.estimated_batch_bytes() >= inner.max_batch_bytes;
        inner
            .queued_events
            .store(state.queue.len(), Ordering::Relaxed);
        inner
            .queued_bytes
            .store(state.queue.bytes(), Ordering::Relaxed);
        inner.reject_below_priority.store(
            state.queue.reject_below_priority(MIN_ENTRY_BYTES),
            Ordering::Release,
        );
        if !has_full_batch {
            state.batch_notified = false;
        }
        (entries, has_more, has_full_batch)
    };

    let cancelled = deliver_entries(inner, entries, allow_retry, shutdown_rx).await;
    FlushOutcome {
        has_more,
        has_full_batch,
        cancelled,
    }
}

struct DropGuard<'a> {
    inner: &'a SinkInner,
    remaining: usize,
}

impl<'a> DropGuard<'a> {
    fn new(inner: &'a SinkInner, remaining: usize) -> Self {
        Self { inner, remaining }
    }

    fn take(&mut self, count: usize) -> Self {
        let taken = count.min(self.remaining);
        self.remaining -= taken;
        Self {
            inner: self.inner,
            remaining: taken,
        }
    }

    fn commit(&mut self, accepted: u64, rejected: u64) {
        let claimed = self.inner.claim_in_flight(self.remaining);
        self.remaining = 0;
        if claimed == 0 {
            return;
        }
        let eff_accepted = accepted.min(claimed as u64);
        let eff_rejected = rejected.min((claimed as u64).saturating_sub(eff_accepted));
        if eff_accepted > 0 {
            self.inner
                .delivered
                .fetch_add(eff_accepted, Ordering::Relaxed);
        }
        if eff_rejected > 0 {
            self.inner
                .dropped
                .fetch_add(eff_rejected, Ordering::Relaxed);
        }
    }
}

impl Drop for DropGuard<'_> {
    fn drop(&mut self) {
        let claimed = self.inner.claim_in_flight(self.remaining);
        if claimed > 0 {
            self.inner
                .dropped
                .fetch_add(claimed as u64, Ordering::Relaxed);
        }
    }
}

struct ResourceGroup {
    source: Attributes,
    res_len: usize,
    records: Vec<u8>,
}

fn assemble_groups(
    inner: &SinkInner,
    groups: &mut Vec<ResourceGroup>,
    expected_len: usize,
) -> Vec<u8> {
    let mut payload = Vec::with_capacity(expected_len);
    let scope = proto::instrumentation_scope();
    for group in groups.drain(..) {
        let resource = encode_resource(&group.source, &inner.default_resource_attrs);
        proto::append_group(&mut payload, resource.as_ref(), &scope, &group.records);
    }
    debug_assert_eq!(payload.len(), expected_len);
    payload
}

async fn deliver_entries(
    inner: &Arc<SinkInner>,
    entries: Vec<QueuedEvent>,
    allow_retry: bool,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    let mut unaccounted = DropGuard::new(inner, entries.len());
    let mut groups: Vec<ResourceGroup> = Vec::new();
    let mut batch_len = 0usize;
    let mut batch_count = 0usize;

    for entry in entries {
        if inner.is_shutdown_expired() {
            inner.buffer_pool.recycle(entry.frame);
            return true;
        }
        let mut index = groups.iter().rposition(|group| {
            same_otlp_resource(
                &group.source,
                &entry.resource,
                &inner.default_resource_attrs,
            )
        });
        let mut delta = proto::logs_batch_add_delta(
            index.map(|i| groups[i].records.len()),
            index.map_or(entry.res_len, |i| groups[i].res_len),
            entry.record_len,
        );
        if batch_count > 0 && batch_len.saturating_add(delta) > inner.max_batch_bytes {
            let payload = assemble_groups(inner, &mut groups, batch_len);
            let guard = unaccounted.take(batch_count);
            if deliver_encoded_batch(inner, payload, guard, allow_retry, shutdown_rx).await {
                return true;
            }
            batch_count = 0;
            batch_len = 0;
            index = None;
            delta = proto::standalone_logs_batch_len(entry.res_len, entry.record_len);
        }

        let group = match index {
            Some(i) => &mut groups[i],
            None => {
                groups.push(ResourceGroup {
                    source: entry.resource,
                    res_len: entry.res_len,
                    records: Vec::new(),
                });
                groups.last_mut().unwrap()
            }
        };
        let start = group.records.len();
        group
            .records
            .reserve(proto::ld_field_len(2, entry.record_len));
        proto::append_header(&mut group.records, 2, entry.record_len);
        let encoded = encode::encode_captured(
            &mut group.records,
            entry.ts,
            entry.severity,
            &entry.context,
            &entry.frame,
            entry.record_len,
        );
        inner.buffer_pool.recycle(entry.frame);
        if encoded.is_none() {
            group.records.truncate(start);
            if start == 0 {
                groups.pop();
            }
            unaccounted.take(1).commit(0, 1);
            report_error_async(
                inner,
                "invalid internal OTLP capture frame".into(),
                shutdown_rx,
            )
            .await;
            continue;
        }
        batch_len += delta;
        batch_count += 1;
    }

    if batch_count == 0 {
        return false;
    }
    if inner.is_shutdown_expired() {
        return true;
    }
    let payload = assemble_groups(inner, &mut groups, batch_len);
    let guard = unaccounted.take(batch_count);
    deliver_encoded_batch(inner, payload, guard, allow_retry, shutdown_rx).await
}

async fn report_error_async(
    inner: &Arc<SinkInner>,
    message: String,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    if inner.is_shutdown_expired() {
        return;
    }
    if *shutdown_rx.borrow() {
        inner.push_error(message);
        return;
    }
    let mut handle = inner.spawn_error(message);
    let mut shutdown = std::pin::pin!(shutdown_rx.wait_for(|closed| *closed));
    let mut timeout = std::pin::pin!(tokio::time::sleep(inner.endpoint.request_timeout));
    std::future::poll_fn(|cx| {
        if Pin::new(&mut handle).poll(cx).is_ready()
            || timeout.as_mut().poll(cx).is_ready()
            || shutdown.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(());
        }
        Poll::Pending
    })
    .await;
}

async fn deliver_encoded_batch(
    inner: &Arc<SinkInner>,
    batch: Vec<u8>,
    mut in_flight: DropGuard<'_>,
    allow_retry: bool,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    if inner.is_shutdown_expired() {
        return true;
    }
    let ctx = TransportContext {
        client: &inner.client,
        endpoint: &inner.endpoint,
        max_retries: inner.max_retries,
        shutdown_drain_timeout: inner.shutdown_drain_timeout,
    };
    let res = send_batch(
        ctx,
        batch,
        in_flight.remaining,
        allow_retry,
        shutdown_rx,
        || inner.remaining_shutdown_budget(),
    )
    .await;

    match res {
        SendOutcome::Delivered(ack) => {
            in_flight.commit(ack.accepted, ack.rejected);
            if let Some(msg) = ack.partial_error {
                report_error_async(inner, msg, shutdown_rx).await;
            }
            false
        }
        SendOutcome::ShutdownCancelled(maybe_err) => {
            drop(in_flight);
            if let Some(err) = maybe_err {
                report_error_async(inner, err, shutdown_rx).await;
            }
            true
        }
        SendOutcome::Failed(err) => {
            drop(in_flight);
            report_error_async(inner, err, shutdown_rx).await;
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read as _;
    use std::net::SocketAddr;
    use std::net::TcpListener;
    use std::net::TcpStream;

    use daymark::Emitter;
    use flate2::read::GzDecoder;
    use prost::Message as _;

    use super::*;
    use crate::config::Compression;

    const OK_PROTO_RESP: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

    fn read_http_request(stream: &mut TcpStream) -> Option<(String, Vec<u8>)> {
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            let n = stream.read(&mut tmp).unwrap();
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let content_length: usize = head
            .lines()
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse().ok())
                    .flatten()
            })
            .unwrap_or(0);
        while buf.len() - header_end < content_length {
            let n = stream.read(&mut tmp).unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        Some((head, buf[header_end..header_end + content_length].to_vec()))
    }

    fn decode_body(head: &str, raw: &[u8]) -> Vec<u8> {
        if head
            .to_ascii_lowercase()
            .contains("content-encoding: gzip\r\n")
        {
            let mut out = Vec::new();
            GzDecoder::new(raw).read_to_end(&mut out).unwrap();
            out
        } else {
            raw.to_vec()
        }
    }

    fn spawn_server(
        count: usize,
        mut handler: impl FnMut(usize, String, Vec<u8>, &mut TcpStream) + Send + 'static,
    ) -> (SocketAddr, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            for idx in 0..count {
                let (mut stream, _) = listener.accept().unwrap();
                let (head, raw) = read_http_request(&mut stream).unwrap();
                let body = decode_body(&head, &raw);
                handler(idx, head, body, &mut stream);
                let _ = stream.flush();
            }
        });
        (addr, handle)
    }

    #[test]
    fn test_spawn_requires_tokio_and_spawn_on_works_from_sync_thread() {
        assert!(OtlpSink::spawn(OtlpSinkConfig::new("http://127.0.0.1:4318")).is_err());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let sink = OtlpSink::spawn_on(
            rt.handle(),
            OtlpSinkConfig::new("http://127.0.0.1:4318/v1/logs?token=secret-query")
                .push_interval(Duration::from_secs(60)),
        )
        .unwrap();
        let dbg = format!("{sink:?}");
        assert!(dbg.contains("http://127.0.0.1:4318/v1/logs") && !dbg.contains("secret-query"));
        rt.block_on(sink.shutdown());
    }

    #[tokio::test]
    async fn test_roundtrip_retry_partial_success_and_validation() {
        assert!(OtlpSink::spawn(OtlpSinkConfig::new("ftp://bad")).is_err());
        assert!(
            OtlpSink::spawn(
                OtlpSinkConfig::new("http://127.0.0.1:4318").header("Content-Type", "text/plain")
            )
            .is_err()
        );
        let custom_c = ClientBuilder::new()
            .timeout(Duration::from_millis(25))
            .build()
            .unwrap();
        let s = OtlpSink::spawn(
            OtlpSinkConfig::new("http://127.0.0.1:4318")
                .client(custom_c)
                .push_interval(Duration::from_secs(60)),
        )
        .unwrap();
        assert!(!s.handle.inner.endpoint.apply_builder_timeout);
        s.shutdown().await;

        let captured = Arc::new(Mutex::new(Vec::<(String, Vec<u8>)>::new()));
        let captured_c = captured.clone();
        let (addr, server) = spawn_server(2, move |idx, head, body, stream| {
            captured_c.lock().unwrap().push((head, body));
            if idx == 0 {
                stream
                    .write_all(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy")
                    .unwrap();
            } else {
                let pb = proto::ExportLogsServiceResponse {
                    partial_success: Some(proto::ExportLogsPartialSuccess {
                        rejected_log_records: 1,
                        error_message: "bad".to_owned(),
                    }),
                }
                .encode_to_vec();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    pb.len()
                );
                stream.write_all(resp.as_bytes()).unwrap();
                stream.write_all(&pb).unwrap();
            }
        });

        let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let errors_c = errors.clone();
        let sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{addr}"))
                .header("Authorization", "Bearer secret-token")
                .push_interval(Duration::from_secs(60))
                .on_error(move |msg| errors_c.lock().unwrap().push(msg.to_owned())),
        )
        .unwrap();
        let emitter = Emitter::builder()
            .resource("service", "checkout")
            .sink(sink.clone())
            .build();
        emitter
            .context()
            .with("tenant_id", "acme")
            .with("trace_id", "4bf92f3577b34da6a3ce929d0e0e4736")
            .with("trace_flags", "01")
            .run(|| {
                daymark::event!("checkout.started", items = 3u64);
                daymark::event!("checkout.slow", level = "warn", duration_s = 1.25f64);
            });

        assert!(sink.flush().await);
        sink.shutdown().await;
        sink.shutdown().await;
        server.join().unwrap();

        assert_eq!(
            sink.stats(),
            OtlpStats {
                delivered: 1,
                dropped: 1,
                queued_events: 0,
                queued_bytes: 0,
            }
        );
        assert!(
            errors
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.contains("rejected 1/2 log record(s)") && e.contains("bad"))
        );
        let batches = captured.lock().unwrap();
        assert_eq!(batches.len(), 2);
        let (head, payload) = &batches[1];
        assert!(head.starts_with("POST /v1/logs HTTP/1.1"));
        assert!(
            head.to_ascii_lowercase()
                .contains("content-encoding: gzip\r\n")
        );
        let req = proto::ExportLogsServiceRequest::decode(payload.as_slice()).unwrap();
        assert_eq!(req.resource_logs[0].scope_logs[0].log_records.len(), 2);
    }

    #[tokio::test]
    async fn test_batch_split_oversize_rejection_and_fast_reject_saturation() {
        let sizes: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
        let sizes_c = sizes.clone();
        let (addr, server) = spawn_server(2, move |_, _, body, stream| {
            sizes_c.lock().unwrap().push(body.len());
            stream.write_all(OK_PROTO_RESP).unwrap();
        });

        let oversize_errors = Arc::new(AtomicUsize::new(0));
        let oversize_errors_c = oversize_errors.clone();
        let sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{addr}"))
                .compression(Compression::None)
                .max_batch_bytes(350)
                .max_single_event_bytes(250)
                .push_interval(Duration::from_secs(60))
                .on_error(move |_| {
                    oversize_errors_c.fetch_add(1, Ordering::Relaxed);
                    daymark::event!("reentrant.oversize.must_not_recurse", level = "error");
                }),
        )
        .unwrap();
        Emitter::builder()
            .sink(sink.clone())
            .build()
            .context()
            .run(|| {
                daymark::event!("split.a", level = "info", payload = "a".repeat(120));
                daymark::event!("split.b", level = "info", payload = "b".repeat(120));
                daymark::event!("oversize.c", level = "info", payload = "c".repeat(300));
            });
        sink.shutdown().await;
        assert_eq!(oversize_errors.load(Ordering::Relaxed), 1);
        server.join().unwrap();
        assert_eq!((sink.stats().delivered, sink.stats().dropped), (2, 1));
        assert!(sizes.lock().unwrap().iter().all(|&sz| sz <= 350));

        let sat = OtlpSink::spawn(
            OtlpSinkConfig::new("http://127.0.0.1:4318")
                .compression(Compression::None)
                .max_queue_events(2)
                .max_batch_events(16)
                .push_interval(Duration::from_secs(60))
                .shutdown_drain_timeout(Duration::ZERO),
        )
        .unwrap();
        Emitter::builder()
            .sink(sat.clone())
            .build()
            .context()
            .run(|| {
                daymark::event!("q.info.1", level = "info");
                daymark::event!("q.info.2", level = "info");
                assert_eq!(
                    sat.handle
                        .inner
                        .reject_below_priority
                        .load(Ordering::Acquire),
                    2
                );
                daymark::event!("q.debug.fast_dropped", level = "debug");
                daymark::event!("q.info.fast_dropped", level = "info");
                daymark::event!("q.warn.evicts_info", level = "warn");
                daymark::event!("q.error.evicts_info", level = "error");
                assert_eq!(
                    sat.handle
                        .inner
                        .reject_below_priority
                        .load(Ordering::Acquire),
                    3
                );
                daymark::event!("q.warn.fast_dropped", level = "warn");
                daymark::event!(
                    "q.error.evicts_warn",
                    level = daymark::Value::serde(&"error")
                );
                assert_eq!(
                    sat.handle
                        .inner
                        .reject_below_priority
                        .load(Ordering::Acquire),
                    4
                );
            });
        assert_eq!((sat.stats().queued_events, sat.stats().dropped), (2, 6));
        sat.shutdown().await;
        assert_eq!((sat.stats().queued_events, sat.stats().dropped), (0, 8));
    }

    #[tokio::test]
    async fn test_concurrent_flush_shutdown_cancellation_drop_and_content_type() {
        let (in_flight_tx, in_flight_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut in_flight_tx = Some(in_flight_tx);
        let (addr, server) = spawn_server(2, move |idx, _, _, stream| {
            if idx == 0 {
                if let Some(tx) = in_flight_tx.take() {
                    let _ = tx.send(());
                }
                let _ = release_rx.recv();
            }
            stream.write_all(OK_PROTO_RESP).unwrap();
        });

        let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let errors_c = errors.clone();
        let sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{addr}"))
                .compression(Compression::None)
                .max_batch_events(1)
                .push_interval(Duration::from_secs(60))
                .on_error(move |msg| errors_c.lock().unwrap().push(msg.to_owned())),
        )
        .unwrap();
        Emitter::builder()
            .sink(sink.clone())
            .build()
            .context()
            .run(|| {
                daymark::event!("overlap.first", level = "info");
                daymark::event!("overlap.second", level = "info");
            });
        let flush_task = tokio::spawn({
            let s = sink.clone();
            async move { s.flush().await }
        });
        in_flight_rx.await.unwrap();
        let shutdown_task = tokio::spawn({
            let s = sink.clone();
            async move { s.shutdown().await }
        });
        let late_flush_task = tokio::spawn({
            let s = sink.clone();
            async move { s.flush().await }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!late_flush_task.is_finished());
        let _ = release_tx.send(());
        assert!(flush_task.await.unwrap());
        assert!(late_flush_task.await.unwrap());
        shutdown_task.await.unwrap();
        server.join().unwrap();
        assert!(errors.lock().unwrap().is_empty());
        assert_eq!((sink.stats().delivered, sink.stats().dropped), (2, 0));

        let (got_tx, got_rx) = oneshot::channel();
        let (rel_tx, rel_rx) = std::sync::mpsc::channel();
        let mut got_tx = Some(got_tx);
        let (stall_addr, stall_srv) = spawn_server(1, move |_, _, _, _| {
            if let Some(tx) = got_tx.take() {
                let _ = tx.send(());
            }
            let _ = rel_rx.recv_timeout(Duration::from_secs(2));
        });
        let stall = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{stall_addr}/v1/logs"))
                .compression(Compression::None)
                .request_timeout(Duration::from_secs(5))
                .shutdown_drain_timeout(Duration::from_millis(60))
                .push_interval(Duration::from_secs(60)),
        )
        .unwrap();
        Emitter::builder()
            .sink(stall.clone())
            .build()
            .context()
            .run(|| {
                daymark::event!("stalled.on.shutdown", level = "info");
            });
        let stall_flush = tokio::spawn({
            let s = stall.clone();
            async move { s.flush().await }
        });
        got_rx.await.unwrap();
        assert!(!stall.flush_timeout(Duration::from_millis(15)).await);
        stall.shutdown().await;
        assert!(!stall_flush.await.unwrap());
        assert_eq!((stall.stats().delivered, stall.stats().dropped), (0, 1));
        let _ = rel_tx.send(());
        stall_srv.join().unwrap();

        let (ct_addr, ct_srv) = spawn_server(1, |_, _, _, stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
        });
        let ct_errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let ct_errors_c = ct_errors.clone();
        let ct_sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{ct_addr}/v1/logs"))
                .compression(Compression::None)
                .push_interval(Duration::from_secs(60))
                .on_error(move |msg| ct_errors_c.lock().unwrap().push(msg.to_owned())),
        )
        .unwrap();
        let done_rx = ct_sink.handle.inner.worker_done_tx.subscribe();
        Emitter::builder()
            .sink(ct_sink.clone())
            .build()
            .context()
            .run(|| {
                daymark::event!("bad.content_type", level = "info");
            });
        assert!(ct_sink.flush().await);
        assert_eq!((ct_sink.stats().delivered, ct_sink.stats().dropped), (0, 1));
        assert!(
            ct_errors
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.contains("Content-Type 'text/plain'"))
        );
        drop(ct_sink);
        let mut done_rx = done_rx;
        tokio::time::timeout(Duration::from_secs(2), done_rx.wait_for(|v| v.is_some()))
            .await
            .expect("dropping last OtlpSink handle must terminate worker task")
            .unwrap();
        ct_srv.join().unwrap();
    }

    #[tokio::test]
    async fn test_worker_panic_cleanup_no_400_retry_and_reentrant_on_error() {
        let (redir_addr, redir_srv) = spawn_server(1, move |_, _, _, stream| {
            let resp = "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1/next\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            stream.write_all(resp.as_bytes()).unwrap();
        });
        let panicking_client = ClientBuilder::new()
            .redirect(redirect::Policy::custom(|_| {
                assert!(Context::current_if_enabled().is_none());
                panic!("boom in redirect")
            }))
            .build()
            .unwrap();
        let panic_sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{redir_addr}"))
                .client(panicking_client)
                .compression(Compression::None)
                .max_batch_events(1)
                .push_interval(Duration::from_secs(60)),
        )
        .unwrap();
        Emitter::builder()
            .sink(panic_sink.clone())
            .build()
            .context()
            .run(|| {
                daymark::event!("panic.first", level = "info");
                daymark::event!("panic.second_queued", level = "info");
            });
        assert!(!panic_sink.flush().await);
        panic_sink.shutdown().await;
        redir_srv.join().unwrap();
        assert_eq!(
            (panic_sink.stats().queued_events, panic_sink.stats().dropped),
            (0, 2)
        );

        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_c = attempts.clone();
        let (err_addr, err_srv) = spawn_server(1, move |_, _, _, stream| {
            attempts_c.fetch_add(1, Ordering::SeqCst);
            let _ = stream.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 64\r\n\r\n");
            let _ = stream.flush();
            std::thread::sleep(Duration::from_millis(120));
        });
        let cb_calls = Arc::new(AtomicUsize::new(0));
        let cb_calls_c = cb_calls.clone();
        let err_sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{err_addr}/v1/logs"))
                .compression(Compression::None)
                .request_timeout(Duration::from_millis(60))
                .max_retries(2)
                .push_interval(Duration::from_secs(60))
                .on_error(move |_| {
                    assert!(Context::current_if_enabled().is_none());
                    cb_calls_c.fetch_add(1, Ordering::SeqCst);
                    daymark::event!("reentrant.must_be_suppressed", level = "error");
                    panic!("on_error callback panic must be caught");
                }),
        )
        .unwrap();
        Emitter::builder()
            .sink(err_sink.clone())
            .build()
            .context()
            .run(|| {
                daymark::event!("permanent.400.stalled_body", level = "info");
            });
        assert!(err_sink.flush().await);
        err_sink.shutdown().await;
        err_srv.join().unwrap();
        assert_eq!(
            (
                attempts.load(Ordering::SeqCst),
                cb_calls.load(Ordering::SeqCst)
            ),
            (1, 1)
        );
        assert_eq!(
            (err_sink.stats().delivered, err_sink.stats().dropped),
            (0, 1)
        );

        let mut rate = ErrorLogState::new();
        let t0 = Instant::now();
        assert_eq!(rate.check_emit(t0, ERROR_LOG_INTERVAL), Some(0));
        assert_eq!(
            rate.check_emit(t0 + Duration::from_secs(1), ERROR_LOG_INTERVAL),
            None
        );
        let sup = rate
            .check_emit(t0 + ERROR_LOG_INTERVAL, ERROR_LOG_INTERVAL)
            .unwrap();
        let mut buf = Vec::new();
        write_diagnostic_to(&mut buf, "status 503", sup);
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            "daymark-otel: status 503 (suppressed 1 similar error(s))\n"
        );
    }

    #[tokio::test]
    async fn test_flush_barrier_unpolled_worker_cleanup_and_slow_on_error_shutdown_deadline() {
        let (req_seen_tx, req_seen_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut req_seen_tx = Some(req_seen_tx);
        let (stall_addr, stall_srv) = spawn_server(1, move |_, _, _, stream| {
            if let Some(tx) = req_seen_tx.take() {
                let _ = tx.send(());
            }
            let _ = release_rx.recv();
            stream.write_all(OK_PROTO_RESP).unwrap();
        });
        let barrier_sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{stall_addr}/v1/logs"))
                .compression(Compression::None)
                .push_interval(Duration::from_secs(60)),
        )
        .unwrap();
        let flush_fut = {
            Emitter::builder()
                .sink(barrier_sink.clone())
                .build()
                .context()
                .run(|| daymark::event!("barrier.event"));
            let s = barrier_sink.clone();
            tokio::spawn(async move { s.flush().await })
        };
        req_seen_rx.await.unwrap();
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(
            !flush_fut.is_finished(),
            "flush() must not resolve before stalled HTTP delivery completes"
        );
        let _ = release_tx.send(());
        assert!(flush_fut.await.unwrap());
        barrier_sink.shutdown().await;
        stall_srv.join().unwrap();
        assert_eq!(barrier_sink.stats().delivered, 1);

        let unpolled_sink = std::thread::spawn(|| {
            let unpolled_rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let sink = OtlpSink::spawn_on(
                unpolled_rt.handle(),
                OtlpSinkConfig::new("http://127.0.0.1:4318/v1/logs")
                    .push_interval(Duration::from_secs(60)),
            )
            .unwrap();
            Emitter::builder()
                .sink(sink.clone())
                .build()
                .context()
                .run(|| {
                    daymark::event!("unpolled.queued", level = "info");
                });
            drop(unpolled_rt);
            sink
        })
        .join()
        .unwrap();
        tokio::time::timeout(Duration::from_secs(1), unpolled_sink.shutdown())
            .await
            .expect(
                "shutdown() must complete promptly after worker cancellation before first poll",
            );
        assert_eq!(
            (
                unpolled_sink.stats().queued_events,
                unpolled_sink.stats().dropped
            ),
            (0, 1)
        );

        let (err_addr, err_srv) = spawn_server(1, |_, _, _, stream| {
            let _ = stream.write_all(
                b"HTTP/1.1 400 Bad Request\r\nContent-Length: 3\r\nConnection: close\r\n\r\nbad",
            );
        });
        let (cb_tx, cb_rx) = oneshot::channel();
        let cb_tx = Mutex::new(Some(cb_tx));
        let slow_sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{err_addr}/v1/logs"))
                .compression(Compression::None)
                .push_interval(Duration::from_secs(60))
                .shutdown_drain_timeout(Duration::from_millis(20))
                .on_error(move |_| {
                    if let Some(tx) = cb_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    std::thread::sleep(Duration::from_millis(250));
                }),
        )
        .unwrap();
        Emitter::builder()
            .sink(slow_sink.clone())
            .build()
            .context()
            .run(|| {
                daymark::event!("slow.error.callback", level = "info");
            });
        let slow_flush = tokio::spawn({
            let s = slow_sink.clone();
            async move { s.flush().await }
        });
        cb_rx.await.unwrap();
        let started = Instant::now();
        slow_sink.shutdown().await;
        let elapsed = started.elapsed();
        let _ = slow_flush.await.unwrap();
        err_srv.join().unwrap();
        assert!(
            elapsed < Duration::from_millis(150),
            "shutdown() took {elapsed:?} despite 20ms deadline with 250ms on_error callback"
        );

        let zero_sink = OtlpSink::spawn(
            OtlpSinkConfig::new("http://127.0.0.1:4318/v1/logs")
                .push_interval(Duration::from_secs(60))
                .shutdown_drain_timeout(Duration::ZERO),
        )
        .unwrap();
        Emitter::builder()
            .sink(zero_sink.clone())
            .build()
            .context()
            .run(|| {
                daymark::event!("zero_timeout.queued", level = "info");
            });
        let pending_flush = tokio::spawn({
            let s = zero_sink.clone();
            async move { s.flush().await }
        });
        zero_sink.shutdown().await;
        assert!(
            !pending_flush.await.unwrap(),
            "pending flush() must return false when zero-timeout shutdown drops queued events"
        );
        assert!(
            !zero_sink.flush().await,
            "post-shutdown flush() must return false after zero-timeout abandonment"
        );
        assert_eq!(
            (zero_sink.stats().queued_events, zero_sink.stats().dropped),
            (0, 1)
        );

        let (unpolled_sink_tx, unpolled_sink_rx) = std::sync::mpsc::channel();
        let (release_rt_tx, release_rt_rx) = std::sync::mpsc::channel();
        let rt_thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let sink = OtlpSink::spawn_on(
                rt.handle(),
                OtlpSinkConfig::new("http://127.0.0.1:4318/v1/logs")
                    .push_interval(Duration::from_secs(60))
                    .shutdown_drain_timeout(Duration::ZERO),
            )
            .unwrap();
            Emitter::builder()
                .sink(sink.clone())
                .build()
                .context()
                .run(|| {
                    daymark::event!("unpolled.alive.queued", level = "info");
                });
            unpolled_sink_tx.send(sink).unwrap();
            let _ = release_rt_rx.recv();
            drop(rt);
        });
        let stuck_sink = unpolled_sink_rx.recv().unwrap();
        let flush_before = tokio::spawn({
            let s = stuck_sink.clone();
            async move { s.flush().await }
        });
        tokio::task::yield_now().await;
        stuck_sink.shutdown().await;
        let flush_after = tokio::spawn({
            let s = stuck_sink.clone();
            async move { s.flush().await }
        });
        assert!(
            !tokio::time::timeout(Duration::from_millis(200), flush_before)
                .await
                .expect("pre-shutdown flush must resolve once shutdown returns")
                .unwrap()
        );
        assert!(
            !tokio::time::timeout(Duration::from_millis(200), flush_after)
                .await
                .expect("post-shutdown flush must resolve once shutdown returns")
                .unwrap()
        );
        assert_eq!(
            (stuck_sink.stats().queued_events, stuck_sink.stats().dropped),
            (0, 1)
        );
        let _ = release_rt_tx.send(());
        rt_thread.join().unwrap();
    }

    #[tokio::test]
    async fn nested_records_share_batches_and_preserve_resource_boundaries() {
        use crate::proto::AnyValue;
        use crate::proto::KeyValue;
        use crate::proto::any_value::Value;

        #[derive(serde::Serialize)]
        struct Detail {
            code: u16,
            route: &'static str,
            buckets: [i32; 4],
        }

        let (addr, server) = spawn_server(1, |_, _, bytes, stream| {
            let batch = proto::ExportLogsServiceRequest::decode(bytes.as_slice()).unwrap();
            assert_eq!(batch.resource_logs.len(), 2);
            let mut records = Vec::new();
            for (group, service) in batch.resource_logs.iter().zip(["checkout", "audit"]) {
                assert_eq!(
                    group.resource.as_ref().unwrap().attributes,
                    [KeyValue::string("service.name", service)]
                );
                assert_eq!(group.scope_logs.len(), 1);
                let logs = &group.scope_logs[0];
                assert_eq!(logs.scope, Some(proto::instrumentation_scope()));
                for bytes in &logs.log_records {
                    records.push(proto::LogRecord::decode(bytes.as_slice()).unwrap());
                }
            }
            assert_eq!(records.len(), 3);
            assert_eq!(records[0].event_name, "checkout.finished");
            assert_eq!(records[1].event_name, "checkout.slow");
            assert_eq!(records[2].event_name, "audit.append");
            assert_eq!(records[0].severity_number, 0);
            assert_eq!(records[1].severity_number, 13);
            assert_eq!(records[0].body, Some(AnyValue::string("processed 2")));
            assert_eq!(records[0].attributes, records[1].attributes);
            assert_eq!(records[0].trace_id, [0x11; 16]);
            assert_eq!(records[0].span_id, [0x22; 8]);
            assert_eq!(records[0].flags, 1);
            let attrs = &records[0].attributes;
            assert_eq!(attrs.len(), 4);
            assert_eq!(attrs[0], KeyValue::string("tenant", "inside"));
            assert_eq!(attrs[1], KeyValue::string("code.file.path", "a.rs"));
            assert_eq!(attrs[2].key, "code.line.number");
            assert_eq!(attrs[3].key, "detail");
            let Some(Value::Kvlist(obj)) = &attrs[3].value.as_ref().unwrap().value else {
                panic!()
            };
            assert_eq!(obj.values[1], KeyValue::string("route", "/orders/{id}"));
            let Some(Value::Array(items)) = &obj.values[2].value.as_ref().unwrap().value else {
                panic!()
            };
            assert_eq!(items.values.len(), 4);
            for (item, n) in items.values.iter().zip([-7, 0, 128, 300]) {
                assert_eq!(item.value, Some(Value::Int(n)));
            }
            stream.write_all(OK_PROTO_RESP).unwrap();
        });
        let sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{addr}")).push_interval(Duration::from_secs(60)),
        )
        .unwrap();
        let shop = Emitter::builder()
            .resource("service", "checkout")
            .sink(sink.clone())
            .build();
        let audit = Emitter::builder()
            .resource("service", "audit")
            .sink(sink.clone())
            .build();
        shop.context()
            .with("tenant", "outside")
            .with("trace_id", "11".repeat(16))
            .with("span_id", "22".repeat(8))
            .with("trace_flags", "01")
            .with("code.file.path", "shadowed")
            .run(|| {
                let count = 2;
                daymark::event!("checkout.finished",
                    message = format_args!("processed {count}"),
                    tenant = "inside",
                    callsite = { line: 4, file: "a.rs" },
                    detail = { code: 200u16, route: "/orders/{id}", buckets: [-7, 0, 128, 300] });
                audit.context().run(|| daymark::event!("audit.append"));
                let detail = Detail {
                    code: 200,
                    route: "/orders/{id}",
                    buckets: [-7, 0, 128, 300],
                };
                daymark::event!(
                    "checkout.slow",
                    level = "warn",
                    tenant = "inside",
                    callsite.file = "a.rs",
                    callsite.line = 4,
                    detail
                );
            });
        assert!(sink.flush().await);
        sink.shutdown().await;
        server.join().unwrap();
        assert_eq!((sink.stats().delivered, sink.stats().dropped), (3, 0));
    }

    #[tokio::test]
    async fn shutdown_sends_valid_events_before_reporting_rejections() {
        let delivered = Arc::new(AtomicBool::new(false));
        let sent = delivered.clone();
        let (addr, server) = spawn_server(1, move |_, _, _, stream| {
            sent.store(true, Ordering::Release);
            stream.write_all(OK_PROTO_RESP).unwrap();
        });
        let order = Arc::new(Mutex::new(Vec::new()));
        let callback_order = order.clone();
        let sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{addr}"))
                .max_single_event_bytes(256)
                .push_interval(Duration::from_secs(60))
                .on_error(move |_| {
                    callback_order
                        .lock()
                        .unwrap()
                        .push(delivered.load(Ordering::Acquire))
                }),
        )
        .unwrap();
        let ctx = Emitter::builder().sink(sink.clone()).build().context();
        ctx.run(|| {
            daymark::event!("valid");
            daymark::event!("oversize", payload = "x".repeat(1024));
        });
        assert!(order.lock().unwrap().is_empty());
        sink.shutdown().await;
        assert_eq!((sink.stats().delivered, sink.stats().dropped), (1, 1));
        server.join().unwrap();
        assert_eq!(*order.lock().unwrap(), [true]);
    }

    #[tokio::test]
    async fn diagnostics_cannot_displace_business_events() {
        let (addr, server) = spawn_server(1, |_, _, payload, stream| {
            let batch = proto::ExportLogsServiceRequest::decode(payload.as_slice()).unwrap();
            let records = &batch.resource_logs[0].scope_logs[0].log_records;
            assert_eq!(records.len(), 100);
            for (idx, bytes) in records.iter().enumerate() {
                let record = proto::LogRecord::decode(bytes.as_slice()).unwrap();
                assert_eq!(record.event_name, "query.finished");
                assert_eq!(record.severity_number, 0);
                assert_eq!(
                    record.attributes,
                    vec![proto::KeyValue::string(
                        "outcome",
                        if idx == 99 { "failed" } else { "ok" }
                    )]
                );
            }
            stream.write_all(OK_PROTO_RESP).unwrap();
        });
        let sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{addr}"))
                .max_queue_events(100)
                .max_batch_events(1024)
                .push_interval(Duration::from_secs(60)),
        )
        .unwrap();
        let emitter = Emitter::builder().sink(sink.clone()).build();
        emitter.context().run(|| {
            for n in 1..=1000 {
                let outcome = if n % 100 == 0 { "failed" } else { "ok" };
                daymark::event!("query.finished", outcome);
            }
            daymark::event!("diagnostic", level = "error");
        });
        assert!(sink.flush().await);
        sink.shutdown().await;
        server.join().unwrap();
        assert_eq!((sink.stats().delivered, sink.stats().dropped), (100, 901));
    }

    #[tokio::test]
    async fn test_oversize_error_does_not_evict_healthy_info_and_capacity_is_accounted() {
        let (addr, server) = spawn_server(1, move |_, _, _, stream| {
            stream.write_all(OK_PROTO_RESP).unwrap();
        });
        let errors = Arc::new(Mutex::new(Vec::new()));
        let errors_c = errors.clone();
        let sink = OtlpSink::spawn(
            OtlpSinkConfig::new(format!("http://{addr}"))
                .compression(Compression::None)
                .max_queue_events(1)
                .max_single_event_bytes(256)
                .push_interval(Duration::from_secs(60))
                .on_error(move |msg| errors_c.lock().unwrap().push(msg.to_owned())),
        )
        .unwrap();
        Emitter::builder()
            .sink(sink.clone())
            .build()
            .context()
            .run(|| {
                daymark::event!("healthy.info", level = "info");
                daymark::event!(
                    "rpc.failed",
                    level = "error",
                    error = serde_json::json!({"message":"x".repeat(125),"code":500}),
                    callsite = serde_json::json!({"file":"src/main.rs","line":126}),
                );
                daymark::event!("oversize.msg", level = "error", message = "x".repeat(260));
                let neg_vals = [-1i64; 32];
                daymark::event!("oversize.neg_i64", level = "error", values = &neg_vals[..]);
                Context::current()
                    .with("huge", "b".repeat(260))
                    .run(|| daymark::event!("oversize.context", level = "error"));
            });
        assert_eq!(sink.stats().queued_events, 1);
        assert_eq!(sink.stats().dropped, 4);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(errors.lock().unwrap().len(), 4);
        assert_eq!(sink.stats().queued_events, 1);
        sink.shutdown().await;
        server.join().unwrap();
        assert_eq!(sink.stats().delivered, 1);
        assert_eq!(sink.stats().dropped, 4);

        let budgeted = OtlpSink::spawn(
            OtlpSinkConfig::new("http://127.0.0.1:4318")
                .compression(Compression::None)
                .max_queue_bytes(1_000)
                .push_interval(Duration::from_secs(60))
                .shutdown_drain_timeout(Duration::ZERO),
        )
        .unwrap();
        Emitter::builder()
            .sink(budgeted.clone())
            .build()
            .context()
            .run(|| {
                for _ in 0..10 {
                    daymark::event!("a.b", level = "info");
                }
            });
        let stats = budgeted.stats();
        assert!(stats.queued_bytes <= 1_000);
        assert!(
            stats.queued_events <= 5,
            "retained frame capacity must count against max_queue_bytes, got {stats:?}"
        );
        budgeted.shutdown().await;
    }

    #[test]
    fn test_gzip_spawn_blocking_respects_shutdown_deadline_on_drop() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (tx, rx) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = rx.recv_timeout(Duration::from_secs(2));
            });
            tokio::time::sleep(Duration::from_millis(10)).await;

            let flush_sink = OtlpSink::spawn(
                OtlpSinkConfig::new("http://127.0.0.1:4318")
                    .max_batch_events(1)
                    .request_timeout(Duration::from_millis(30))
                    .max_retries(0)
                    .on_error(|_| {}),
            )
            .unwrap();
            Emitter::builder().sink(flush_sink.clone()).build().context().run(|| {
                daymark::event!("big.gzip.flush", level = "info", payload = "x".repeat(8_192));
            });
            tokio::time::timeout(Duration::from_millis(250), flush_sink.flush())
                .await
                .expect("normal flush must time out gzip compression instead of hanging");
            assert_eq!(flush_sink.stats().dropped, 1);
            flush_sink.shutdown().await;

            let sentinel = Arc::new(());
            let weak = Arc::downgrade(&sentinel);
            let sink = OtlpSink::spawn(
                OtlpSinkConfig::new("http://127.0.0.1:4318")
                    .max_batch_events(1)
                    .shutdown_drain_timeout(Duration::from_millis(15))
                    .on_error(move |_| {
                        std::hint::black_box(&sentinel);
                    }),
            )
            .unwrap();
            Emitter::builder().sink(sink.clone()).build().context().run(|| {
                daymark::event!("big.gzip", level = "info", payload = "x".repeat(8_192));
            });
            tokio::time::sleep(Duration::from_millis(15)).await;
            drop(sink);
            tokio::time::sleep(Duration::from_millis(80)).await;
            assert_eq!(
                weak.strong_count(),
                0,
                "worker must exit within shutdown_drain_timeout even while gzip spawn_blocking is queued"
            );
            let _ = tx.send(());
            let _ = blocker.await;
        });
    }
}
