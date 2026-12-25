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

use std::sync::Arc;
use std::time::Duration;

use monotelemetry::Emitter;
use monotelemetry::InScope;
use monotelemetry::MemorySink;
use monotelemetry::Scope;
use monotelemetry_snapshot::Counter;
use monotelemetry_snapshot::Delta;
use monotelemetry_snapshot::Gauge;
use monotelemetry_snapshot::SnapshotScheduler;
use monotelemetry_snapshot::every;

#[test]
fn scheduling_without_a_runtime_returns_an_error() {
    let period = Duration::from_secs(1);
    assert!(every(Emitter::default(), period, |_| {}).is_err());
    assert!(SnapshotScheduler::spawn(Emitter::default(), period).is_err());
}

#[tokio::test(start_paused = true)]
async fn snapshots_use_the_emitter_scope_and_include_a_final_delta() {
    let memory = MemorySink::new();
    let emitter = Emitter::builder()
        .source("service", "cache")
        .sink(memory.clone())
        .build();
    assert!(every(emitter.clone(), Duration::ZERO, |_| {}).is_err());
    let hits = Arc::new(Counter::new());
    hits.add(5);
    let entries = Arc::new(Gauge::new(10));
    let mut delta = Delta::from_counter(&hits);
    let request = emitter.scope().with("request_id", "req-99");
    async {
        let total = hits.clone();
        let size = entries.clone();
        let task = every(emitter, Duration::from_secs(2), move |tick| {
            monotelemetry::event!(
                "cache.snapshot",
                total = total.get(),
                delta = delta.sample(&total),
                entries = size.get(),
                seq = tick.sequence,
                is_final = tick.is_final,
            );
        })
        .unwrap();
        hits.add(10);
        entries.dec();
        tokio::time::sleep(Duration::from_secs(3)).await;
        hits.inc();
        entries.set(12);
        task.shutdown().await.unwrap();
        assert_eq!(Scope::current().get("request_id"), Some("req-99"));
    }
    .with_scope(request)
    .await;

    let events = memory.take();
    assert_eq!(events.len(), 2);
    for event in &events {
        assert_eq!(event.name, "cache.snapshot");
        assert_eq!(event.source["service"], "cache");
        assert!(event.context.is_empty());
    }
    assert_eq!(events[0].body["seq"], 1);
    assert_eq!(events[0].body["delta"], 10);
    assert_eq!(events[0].body["entries"], 9);
    assert_eq!(events[0].body["is_final"], false);
    assert_eq!(events[1].body["seq"], 2);
    assert_eq!(events[1].body["total"], 16);
    assert_eq!(events[1].body["delta"], 1);
    assert_eq!(events[1].body["entries"], 12);
    assert_eq!(events[1].body["is_final"], true);
}

#[tokio::test(start_paused = true)]
async fn dropping_a_component_or_registration_stops_its_snapshots() {
    let memory = MemorySink::new();
    let emitter = Emitter::builder().sink(memory.clone()).build();
    let scheduler = SnapshotScheduler::spawn(emitter, Duration::from_secs(2)).unwrap();
    let ops = Arc::new(Counter::new());
    ops.add(42);
    scheduler.register_weak(Arc::downgrade(&ops), |counter, _| {
        monotelemetry::event!("shard.snapshot", ops = counter.get());
    });
    let handle = scheduler.handle();
    let guard = scheduler.register_fn(move |tick| {
        monotelemetry::event!("guarded.snapshot", seq = tick.sequence);
        let _ = handle.register_fn(|_| monotelemetry::event!("cancelled"));
    });

    tokio::time::sleep(Duration::from_secs(3)).await;
    let events = memory.take();
    assert_eq!(events.len(), 2);
    assert!(
        events
            .iter()
            .any(|e| e.name == "shard.snapshot" && e.body["ops"] == 42)
    );
    assert!(
        events
            .iter()
            .any(|e| e.name == "guarded.snapshot" && e.body["seq"] == 1)
    );

    drop(ops);
    drop(guard);
    tokio::time::sleep(Duration::from_secs(2)).await;
    scheduler.shutdown().await.unwrap();
    assert!(memory.take().is_empty());
}

#[tokio::test(start_paused = true)]
async fn shutdown_reports_a_failed_capture_task() {
    let task = every(Emitter::default(), Duration::from_secs(1), |_| {
        panic!("capture failed");
    })
    .unwrap();
    let error = task.shutdown().await.unwrap_err();
    assert!(error.message().contains("snapshot task failed"));
}
