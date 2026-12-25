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
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use monotelemetry::Baggage;
use monotelemetry::Emitter;
use monotelemetry::InScope;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio::time::MissedTickBehavior;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotError {
    message: String,
}

impl SnapshotError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SnapshotError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tick {
    pub elapsed: Duration,
    pub since_start: Duration,
    pub sequence: u64,
    pub is_final: bool,
}

#[derive(Debug, Default)]
pub struct Counter(AtomicU64);

impl Counter {
    pub const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    #[inline]
    pub fn inc(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn add(&self, n: u64) {
        self.0.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Default)]
pub struct Gauge(AtomicI64);

impl Gauge {
    pub const fn new(value: i64) -> Self {
        Self(AtomicI64::new(value))
    }

    #[inline]
    pub fn set(&self, value: i64) {
        self.0.store(value, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn dec(&self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn add(&self, delta: i64) {
        self.0.fetch_add(delta, Ordering::Relaxed);
    }

    #[inline]
    pub fn sub(&self, delta: i64) {
        self.0.fetch_sub(delta, Ordering::Relaxed);
    }

    #[inline]
    pub fn get(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Delta {
    last: u64,
}

impl Delta {
    pub const fn new() -> Self {
        Self { last: 0 }
    }

    pub fn from_counter(counter: &Counter) -> Self {
        Self {
            last: counter.get(),
        }
    }

    #[inline]
    pub fn sample(&mut self, counter: &Counter) -> u64 {
        let current = counter.get();
        let diff = current.wrapping_sub(self.last);
        self.last = current;
        diff
    }
}

#[derive(Debug)]
#[must_use]
pub struct SnapshotTask {
    stop: oneshot::Sender<()>,
    join: JoinHandle<()>,
}

impl SnapshotTask {
    pub async fn shutdown(self) -> Result<(), SnapshotError> {
        let _ = self.stop.send(());
        self.join
            .await
            .map_err(|err| SnapshotError::new(format!("snapshot task failed: {err}")))
    }
}

pub fn every(
    emitter: Emitter,
    period: Duration,
    capture: impl FnMut(Tick) + Send + 'static,
) -> Result<SnapshotTask, SnapshotError> {
    let handle = tokio::runtime::Handle::try_current()
        .map_err(|err| SnapshotError::new(format!("snapshot requires a Tokio runtime: {err}")))?;
    every_on(&handle, emitter, period, capture)
}

pub fn every_on(
    handle: &tokio::runtime::Handle,
    emitter: Emitter,
    period: Duration,
    mut capture: impl FnMut(Tick) + Send + 'static,
) -> Result<SnapshotTask, SnapshotError> {
    if period.is_zero() {
        return Err(SnapshotError::new(
            "snapshot period must be greater than zero",
        ));
    }
    let started = Instant::now();
    let Some(first) = started.checked_add(period) else {
        return Err(SnapshotError::new(
            "snapshot period exceeds representable Instant range",
        ));
    };
    let (stop, mut shutdown) = oneshot::channel();
    let join = handle.spawn(
        async move {
            let mut last = started;
            let mut sequence = 0u64;
            let mut interval = tokio::time::interval_at(first, period);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                let is_final = tokio::select! {
                    biased;
                    result = &mut shutdown => {
                        if result.is_err() {
                            return;
                        }
                        true
                    }
                    _ = interval.tick() => false,
                };
                let now = Instant::now();
                sequence = sequence.saturating_add(1);
                capture(Tick {
                    elapsed: now.saturating_duration_since(last),
                    since_start: now.saturating_duration_since(started),
                    sequence,
                    is_final,
                });
                if is_final {
                    return;
                }
                last = now;
            }
        }
        .with_scope(emitter.scope().with_context(Baggage::new())),
    );
    Ok(SnapshotTask { stop, join })
}

type Capture = Box<dyn FnMut(Tick) -> bool + Send>;

#[must_use]
#[derive(Debug)]
pub struct SnapshotGuard {
    alive: Arc<AtomicBool>,
}

impl Drop for SnapshotGuard {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
    }
}

#[derive(Debug, Clone)]
pub struct SnapshotHandle {
    slots: Weak<Mutex<Vec<Capture>>>,
}

impl SnapshotHandle {
    pub fn register_fn(&self, mut capture: impl FnMut(Tick) + Send + 'static) -> SnapshotGuard {
        let alive = Arc::new(AtomicBool::new(true));
        let guard = SnapshotGuard {
            alive: alive.clone(),
        };
        if let Some(slots) = self.slots.upgrade() {
            let mut slots = slots.lock().unwrap();
            slots.push(Box::new(move |tick| {
                if !alive.load(Ordering::Acquire) {
                    return false;
                }
                capture(tick);
                alive.load(Ordering::Acquire)
            }));
        }
        guard
    }

    pub fn register_weak<T: Send + Sync + 'static>(
        &self,
        target: Weak<T>,
        mut capture: impl FnMut(&T, Tick) + Send + 'static,
    ) {
        if let Some(slots) = self.slots.upgrade() {
            let mut slots = slots.lock().unwrap();
            slots.push(Box::new(move |tick| {
                let Some(component) = target.upgrade() else {
                    return false;
                };
                capture(&component, tick);
                true
            }));
        }
    }
}

#[must_use]
#[derive(Debug)]
pub struct SnapshotScheduler {
    handle: SnapshotHandle,
    task: SnapshotTask,
}

impl SnapshotScheduler {
    pub fn spawn(emitter: Emitter, period: Duration) -> Result<Self, SnapshotError> {
        let handle = tokio::runtime::Handle::try_current().map_err(|err| {
            SnapshotError::new(format!("snapshot requires a Tokio runtime: {err}"))
        })?;
        Self::spawn_on(&handle, emitter, period)
    }

    pub fn spawn_on(
        runtime: &tokio::runtime::Handle,
        emitter: Emitter,
        period: Duration,
    ) -> Result<Self, SnapshotError> {
        let slots = Arc::new(Mutex::new(Vec::<Capture>::new()));
        let handle = SnapshotHandle {
            slots: Arc::downgrade(&slots),
        };
        let task = every_on(runtime, emitter, period, move |tick| {
            let mut batch = {
                let mut slots = slots.lock().unwrap();
                std::mem::take(&mut *slots)
            };
            batch.retain_mut(|capture| capture(tick));
            if !tick.is_final {
                let mut slots = slots.lock().unwrap();
                batch.append(&mut *slots);
                *slots = batch;
            }
        })?;
        Ok(Self { handle, task })
    }

    pub fn handle(&self) -> SnapshotHandle {
        self.handle.clone()
    }

    pub fn register_fn(&self, capture: impl FnMut(Tick) + Send + 'static) -> SnapshotGuard {
        self.handle.register_fn(capture)
    }

    pub fn register_weak<T: Send + Sync + 'static>(
        &self,
        target: Weak<T>,
        capture: impl FnMut(&T, Tick) + Send + 'static,
    ) {
        self.handle.register_weak(target, capture);
    }

    pub async fn shutdown(self) -> Result<(), SnapshotError> {
        self.task.shutdown().await
    }
}
