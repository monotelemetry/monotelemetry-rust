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

use std::sync::Barrier;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Instant;

use monotelemetry_aggregate::Sharded;
use monotelemetry_aggregate::Tracker;

const ITERATIONS: usize = if cfg!(miri) { 8 } else { 500 };

#[test]
fn live_writers_have_distinct_shards_and_exiting_keeps_their_updates() {
    let stats = Sharded::<u64>::default();
    let ready = Barrier::new(8);
    thread::scope(|scope| {
        for id in 1..=8 {
            let stats = &stats;
            let ready = &ready;
            scope.spawn(move || {
                stats.update(|value| *value += id);
                ready.wait();
                stats.update(|value| *value += id);
            });
        }
    });

    let mut values = stats.drain().1;
    values.sort_unstable();
    assert_eq!(values, [2, 4, 6, 8, 10, 12, 14, 16]);
    assert!(stats.drain().1.is_empty());
}

#[test]
fn concurrent_drains_count_each_update_once() {
    #[derive(Default)]
    struct Stats {
        ids: Vec<usize>,
        bytes: usize,
    }

    let stats = Sharded::<Stats>::default();
    let ready = Barrier::new(4);
    let mut ids = thread::scope(|scope| {
        let workers: [_; 4] = std::array::from_fn(|worker| {
            let stats = &stats;
            let ready = &ready;
            scope.spawn(move || {
                ready.wait();
                let mut seen = Vec::new();
                for i in 0..ITERATIONS {
                    stats.update(|s| {
                        s.ids.push(worker * ITERATIONS + i);
                        thread::yield_now();
                        s.bytes += 64;
                    });
                    for shard in stats.drain().1 {
                        assert_eq!(shard.bytes, shard.ids.len() * 64);
                        seen.extend(shard.ids);
                    }
                }
                seen
            })
        });
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect::<Vec<_>>()
    });
    ids.sort_unstable();
    assert_eq!(ids, (0..4 * ITERATIONS).collect::<Vec<_>>());
}

#[test]
fn a_reset_only_affects_the_counter_that_decreased() {
    #[derive(Clone)]
    struct Snapshot {
        hits: u64,
        misses: u64,
    }

    let tracker = Tracker::new();
    tracker.sample(|| Snapshot {
        hits: 120,
        misses: 8,
    });
    let reading = tracker.sample(|| Snapshot {
        hits: 3,
        misses: 10,
    });
    let reset = reading.interval().unwrap();
    assert_eq!(reset.delta(|s| s.hits), 3);
    assert_eq!(reset.delta(|s| s.misses), 2);

    let reading = tracker.sample(|| Snapshot { hits: 8, misses: 0 });
    let next = reading.interval().unwrap();
    assert_eq!(next.delta(|s| s.hits), 5);
    assert_eq!(next.delta(|s| s.misses), 0);
}

#[test]
fn trackers_keep_independent_baselines_after_a_reset() {
    let fast = Tracker::new();
    let slow = Tracker::default();
    assert!(fast.sample(|| u64::MAX - 3).interval().is_none());
    assert!(slow.sample(|| u64::MAX - 3).interval().is_none());

    fast.sample(|| 3);
    let fast = fast.sample(|| 5);
    let slow = slow.sample(|| 5);
    assert_eq!(fast.interval().unwrap().delta(|n| *n), 2);
    assert_eq!(slow.interval().unwrap().delta(|n| *n), 5);
}

#[test]
fn failed_reads_leave_the_last_successful_snapshot_intact() {
    let tracker = Tracker::new();
    let mut readings = [Err("offline"), Ok(30_u64), Err("timeout"), Ok(37), Ok(41)].into_iter();
    let mut sample = || tracker.try_sample(|| readings.next().unwrap());

    assert_eq!(sample().unwrap_err(), "offline");
    let first = sample().unwrap();
    assert_eq!(first.current, 30);
    assert!(first.interval().is_none());
    let after_first = Instant::now();
    assert_eq!(sample().unwrap_err(), "timeout");
    let before_next = Instant::now();
    let next = sample().unwrap();
    let interval = next.interval().unwrap();
    assert!(interval.elapsed >= before_next.duration_since(after_first));
    assert_eq!(interval.delta(|n| *n), 7);
    let last = sample().unwrap();
    assert_eq!(last.interval().unwrap().delta(|n| *n), 4);
}

#[test]
fn concurrent_samples_serialize_snapshot_reads() {
    let source = AtomicU64::new(0);
    let tracker = Tracker::new();
    assert!(
        tracker
            .sample(|| source.load(Ordering::Relaxed))
            .interval()
            .is_none()
    );
    let start = Barrier::new(4);
    thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                start.wait();
                for _ in 0..ITERATIONS {
                    let reading = tracker.sample(|| {
                        source.fetch_add(1, Ordering::Relaxed);
                        thread::yield_now();
                        source.load(Ordering::Relaxed)
                    });
                    assert_eq!(reading.interval().unwrap().delta(|n| *n), 1);
                }
            });
        }
    });
}
