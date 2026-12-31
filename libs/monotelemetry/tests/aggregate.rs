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

#![cfg(feature = "aggregate")]

use monotelemetry::Emitter;
use monotelemetry::aggregate::Sharded;
use monotelemetry::aggregate::Tracker;
use monotelemetry::sink::FilterSink;
use monotelemetry_test::Recorder;

#[test]
fn filtered_events_still_close_both_intervals() {
    let output = Recorder::default();
    let emitter = Emitter::builder()
        .sink(FilterSink::by_name(output.clone(), |name| {
            name == "cache.activity"
        }))
        .build();
    let _guard = emitter.bind();
    let hits = Sharded::<u64>::default();
    let disk = Tracker::new();
    disk.sample(|| 100);
    hits.update(|n| *n += 12);
    let (_, shards) = hits.drain();
    let reading = disk.sample(|| 112);
    monotelemetry::event!(
        "dev.cache.activity",
        hits = shards.into_iter().sum::<u64>(),
        disk_hits = reading.interval().unwrap().delta(|n| *n),
    );

    hits.update(|n| *n += 4);
    let (_, shards) = hits.drain();
    let reading = disk.sample(|| 115);
    monotelemetry::event!(
        "cache.activity",
        hits = shards.into_iter().sum::<u64>(),
        disk_hits = reading.interval().unwrap().delta(|n| *n),
    );
    let events = output.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].body["hits"], 4);
    assert_eq!(events[0].body["disk_hits"], 3);
}
