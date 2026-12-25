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
use monotelemetry::JsonSink;
use monotelemetry::MemorySink;
use monotelemetry_snapshot::Counter;
use monotelemetry_snapshot::Delta;
use monotelemetry_snapshot::Gauge;
use monotelemetry_snapshot::every;

#[derive(Default)]
struct Cache {
    hits: Counter,
    misses: Counter,
    entries: Gauge,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let output = MemorySink::new();
    let emitter = Emitter::builder()
        .source("service", "orders")
        .source("instance_id", "api-0")
        .sink((JsonSink::stdout(), output.clone()))
        .build();
    let cache = Arc::new(Cache::default());
    let mut delta = Delta::new();
    let component = cache.clone();
    let snapshots = every(emitter.clone(), Duration::from_millis(25), move |tick| {
        monotelemetry::event!(
            "cache.snapshot",
            hits_total = component.hits.get(),
            hits_delta = delta.sample(&component.hits),
            misses_total = component.misses.get(),
            entries = component.entries.get(),
            elapsed_s = tick.elapsed.as_secs_f64(),
            is_final = tick.is_final,
        );
    })
    .unwrap();

    async {
        cache.misses.inc();
        cache.entries.inc();
        cache.hits.add(2);
        tokio::time::sleep(Duration::from_millis(35)).await;
        cache.hits.inc();
        monotelemetry::event!("request.finished", outcome = "ok");
        snapshots.shutdown().await.unwrap();
    }
    .with_scope(emitter.scope().with("request_id", "req-1"))
    .await;
    let events = output.take();
    let last = events.last().unwrap();
    assert!(last.context.is_empty());
    assert_eq!(last.name, "cache.snapshot");
    assert_eq!(last.body["is_final"], true);
    assert_eq!(last.body["hits_total"], 3);
    assert_eq!(last.body["misses_total"], 1);
}
