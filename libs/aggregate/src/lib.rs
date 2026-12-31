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

//! Aggregate observations before emitting an event.
//!
//! Use [`Sharded`] for local updates and [`Tracker`] for cumulative snapshots.
//! Drain or sample before event filtering so skipped events still close their intervals.

use std::convert::Infallible;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use thread_local::ThreadLocal;
use try_lock::TryLock;

#[repr(align(64))]
struct Shard<T> {
    windows: [TryLock<Option<T>>; 2],
}

/// Per-thread accumulators that drain together into non-overlapping intervals.
///
/// ```rust
/// use monotelemetry_aggregate::Sharded;
///
/// let sizes = Sharded::<Vec<u64>>::default();
/// sizes.update(|values| values.push(512));
/// let (_, shards) = sizes.drain();
/// assert_eq!(shards.into_iter().flatten().sum::<u64>(), 512);
/// ```
pub struct Sharded<T: Send> {
    init: fn() -> T,
    shards: ThreadLocal<Box<Shard<T>>>,
    active: AtomicUsize,
    start: Mutex<Instant>,
}

impl<T: Default + Send> Default for Sharded<T> {
    fn default() -> Self {
        Self::new(T::default)
    }
}

impl<T: Send> Sharded<T> {
    /// Creates an accumulator with a fresh value for each active thread in each interval.
    ///
    /// ```rust
    /// use monotelemetry_aggregate::Sharded;
    ///
    /// let names = Sharded::new(Vec::<String>::new);
    /// names.update(|items| items.push("upload".into()));
    /// ```
    pub fn new(init: fn() -> T) -> Self {
        Self {
            init,
            shards: ThreadLocal::new(),
            active: AtomicUsize::new(0),
            start: Mutex::new(Instant::now()),
        }
    }

    /// Updates the calling thread’s accumulator. Keep the callback short and avoid
    /// calling `update` or `drain` on this accumulator from inside it.
    ///
    /// ```rust
    /// use monotelemetry_aggregate::Sharded;
    ///
    /// let hits = Sharded::<u64>::default();
    /// hits.update(|n| *n += 1);
    /// ```
    #[inline]
    pub fn update(&self, update: impl FnOnce(&mut T)) {
        let shard = match self.shards.get() {
            Some(shard) => shard,
            None => self.register(),
        };
        let mut attempts = 0;
        loop {
            let active = self.active.load(Ordering::Relaxed);
            if let Some(mut value) = shard.windows[active].try_lock()
                && self.active.load(Ordering::Relaxed) == active
            {
                update(value.get_or_insert_with(self.init));
                return;
            }
            attempts = backoff(attempts);
        }
    }

    /// Starts a new interval and returns the elapsed time and the previous interval’s
    /// updated shards in unspecified order. The first interval starts at construction.
    ///
    /// ```rust
    /// use monotelemetry_aggregate::Sharded;
    ///
    /// let hits = Sharded::<u64>::default();
    /// hits.update(|n| *n += 2);
    /// let (elapsed, shards) = hits.drain();
    /// assert_eq!(shards.into_iter().sum::<u64>(), 2);
    /// assert!(hits.drain().1.is_empty());
    /// ```
    pub fn drain(&self) -> (Duration, Vec<T>) {
        let mut start = self.start.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let previous = self.active.fetch_xor(1, Ordering::Relaxed);
        let elapsed = now.duration_since(*start);
        *start = now;
        let shards = self
            .shards
            .iter()
            .filter_map(|shard| {
                let mut attempts = 0;
                loop {
                    if let Some(mut value) = shard.windows[previous].try_lock() {
                        return value.take();
                    }
                    attempts = backoff(attempts);
                }
            })
            .collect();
        (elapsed, shards)
    }

    #[cold]
    fn register(&self) -> &Shard<T> {
        let _start = self.start.lock().unwrap_or_else(|e| e.into_inner());
        self.shards.get_or(|| {
            Box::new(Shard {
                windows: Default::default(),
            })
        })
    }
}

#[cold]
fn backoff(step: u32) -> u32 {
    const SPINS: u32 = 32;
    const SLEEP: u32 = SPINS + 8;
    if step < SPINS {
        std::hint::spin_loop();
    } else if step < SLEEP {
        std::thread::yield_now();
    } else {
        std::thread::sleep(Duration::from_micros(1 << (step - SLEEP)));
    }
    (step + 1).min(SLEEP + 8)
}

/// Tracks consecutive snapshots of one source. Each snapshot and its clone
/// must retain their readings independently of later updates to the source.
///
/// ```rust
/// use monotelemetry_aggregate::Tracker;
///
/// let tracker = Tracker::new();
/// tracker.sample(|| 100);
/// let reading = tracker.sample(|| 112);
/// assert_eq!(reading.interval().unwrap().delta(|n| *n), 12);
/// ```
#[derive(Debug)]
pub struct Tracker<T> {
    last: Mutex<Option<(Instant, T)>>,
}

impl<T> Default for Tracker<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Tracker<T> {
    /// Creates a tracker without a previous snapshot.
    ///
    /// ```rust
    /// use monotelemetry_aggregate::Tracker;
    ///
    /// let hits = Tracker::<u64>::new();
    /// assert!(hits.sample(|| 8).interval().is_none());
    /// ```
    pub const fn new() -> Self {
        Self {
            last: Mutex::new(None),
        }
    }
}

impl<T: Clone> Tracker<T> {
    /// Reads and stores the next snapshot. Calls on one tracker are serialized,
    /// including the callback, so the callback must not reenter the tracker.
    ///
    /// ```rust
    /// use monotelemetry_aggregate::Tracker;
    ///
    /// let hits = Tracker::new();
    /// let reading = hits.sample(|| 10);
    /// assert_eq!(reading.current, 10);
    /// ```
    pub fn sample(&self, snapshot: impl FnOnce() -> T) -> Reading<T> {
        let Ok(reading) = self.try_sample::<Infallible>(|| Ok(snapshot()));
        reading
    }

    /// Samples like [`sample`](Self::sample), preserving the previous snapshot and
    /// timestamp if the callback returns an error.
    ///
    /// ```rust
    /// use monotelemetry_aggregate::Tracker;
    ///
    /// let hits = Tracker::new();
    /// hits.sample(|| 10);
    /// assert!(hits.try_sample(|| Err("offline")).is_err());
    /// let reading = hits.try_sample(|| Ok::<_, &str>(13))?;
    /// assert_eq!(reading.interval().unwrap().delta(|n| *n), 3);
    /// # Ok::<(), &str>(())
    /// ```
    pub fn try_sample<E>(&self, snapshot: impl FnOnce() -> Result<T, E>) -> Result<Reading<T>, E> {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        let current = snapshot()?;
        let now = Instant::now();
        let previous = last.replace((now, current.clone()));
        Ok(Reading {
            current,
            previous: previous.map(|(at, value)| (now.duration_since(at), value)),
        })
    }
}

/// A successful snapshot with an optional previous sample.
///
/// ```rust
/// use monotelemetry_aggregate::Tracker;
///
/// let tracker = Tracker::new();
/// let reading = tracker.sample(|| 14);
/// assert_eq!(reading.current, 14);
/// assert!(reading.interval().is_none());
/// ```
#[derive(Debug)]
pub struct Reading<T> {
    /// The latest snapshot, available even on the first sample.
    pub current: T,
    previous: Option<(Duration, T)>,
}

impl<T> Reading<T> {
    /// Returns the interval between successful samples, or `None` on the first sample.
    ///
    /// ```rust
    /// use monotelemetry_aggregate::Tracker;
    ///
    /// let hits = Tracker::new();
    /// hits.sample(|| 10);
    /// let reading = hits.sample(|| 12);
    /// let interval = reading.interval().unwrap();
    /// assert_eq!((*interval.previous, *interval.current), (10, 12));
    /// ```
    pub fn interval(&self) -> Option<Interval<'_, T>> {
        let (elapsed, previous) = self.previous.as_ref()?;
        Some(Interval {
            elapsed: *elapsed,
            previous,
            current: &self.current,
        })
    }
}

/// Two consecutive successful snapshots and the time between them.
///
/// ```rust
/// use monotelemetry_aggregate::Tracker;
///
/// let tracker = Tracker::new();
/// tracker.sample(|| 100);
/// let reading = tracker.sample(|| 120);
/// if let Some(interval) = reading.interval() {
///     println!(
///         "{} uploads in {:?}",
///         interval.delta(|n| *n),
///         interval.elapsed
///     );
/// }
/// ```
#[derive(Debug)]
pub struct Interval<'a, T> {
    /// Monotonic time between the samples.
    pub elapsed: Duration,
    /// The earlier snapshot.
    pub previous: &'a T,
    /// The later snapshot.
    pub current: &'a T,
}

impl<T> Interval<'_, T> {
    /// Returns the increase in a cumulative counter. A decrease counts as a reset
    /// to zero, so the result is the current value of that counter.
    ///
    /// ```rust
    /// use monotelemetry_aggregate::Tracker;
    ///
    /// let stats = Tracker::new();
    /// stats.sample(|| (10, 4));
    /// let reading = stats.sample(|| (13, 1));
    /// let interval = reading.interval().unwrap();
    /// assert_eq!(interval.delta(|s| s.0), 3);
    /// assert_eq!(interval.delta(|s| s.1), 1);
    /// ```
    pub fn delta(&self, field: impl Fn(&T) -> u64) -> u64 {
        let current = field(self.current);
        let previous = field(self.previous);
        current.checked_sub(previous).unwrap_or(current)
    }
}
