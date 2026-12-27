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

use std::hint::black_box;
use std::io;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Instant;

use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::FilterSink;
use monotelemetry::Scope;
use monotelemetry::Sink;

struct CountingSink(AtomicU64);

impl Sink for CountingSink {
    fn emit(&self, event: Event) {
        black_box(event);
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

struct DiscardWriter;

impl Sink for DiscardWriter {
    fn emit(&self, event: Event) {
        serde_json::to_writer(DiscardWriter, &event).unwrap();
    }
}

impl io::Write for DiscardWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        black_box(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn bench(name: &str, iters: u64, mut f: impl FnMut()) {
    for _ in 0..(iters / 10).max(1_000) {
        f();
    }
    let mut samples_ns = [0.0f64; 5];
    for sample in &mut samples_ns {
        let start = Instant::now();
        for _ in 0..iters {
            f();
        }
        let elapsed = start.elapsed();
        *sample = elapsed.as_nanos() as f64 / iters as f64;
    }
    samples_ns.sort_by(f64::total_cmp);
    let median_ns = samples_ns[samples_ns.len() / 2];
    let ops_per_sec = if median_ns > 0.0 {
        1e9 / median_ns
    } else {
        f64::INFINITY
    };
    println!(
        "{name:38} {median_ns:9.2} ns/op   ({:8.2} M ops/s)",
        ops_per_sec / 1e6
    );
}

fn main() {
    bench("unbound_event", 2_000_000, || {
        monotelemetry::event!("query.plan", plan = black_box(42));
    });

    let emitter = Emitter::builder()
        .source("service", "query")
        .sink(FilterSink::by_name(
            CountingSink(AtomicU64::new(0)),
            |name| name != "query.plan",
        ))
        .build();
    let query = emitter.scope().with("query_id", "q42");
    {
        let _scope = query.enter();
        bench("filtered_name", 1_000_000, || {
            monotelemetry::event!("query.plan", plan = format!("plan={}", black_box(42)),);
        });

        bench("enabled_5_scalars", 1_000_000, || {
            monotelemetry::event!(
                "query.detail",
                rows = black_box(42u64),
                status = black_box(200u64),
                duration_s = black_box(0.018f64),
                retries = black_box(0u64),
                ok = black_box(true),
            );
        });

        bench("event_with_context", 1_000_000, || {
            let rows = black_box(42u64);
            monotelemetry::event!("partition.read", rows, read_bytes = black_box(4096));
        });

        bench("current_context", 1_000_000, || {
            let _ = black_box(Scope::current());
        });

        bench("context_with_field", 100_000, || {
            let _ = black_box(query.with("fragment_id", black_box("42")));
        });
    }

    let mut worker = Emitter::builder().sink(CountingSink(AtomicU64::new(0)));
    for i in 0..32 {
        worker = worker.source(format!("field_{i}"), i);
    }
    let mut request = worker.build().scope();
    for i in 0..16 {
        request = request.with(format!("field_{i}"), i);
    }
    {
        let _scope = request.enter();
        bench("event_with_large_source", 500_000, || {
            monotelemetry::event!("partition.read", rows = black_box(42u64));
        });
        bench("extend_large_context", 100_000, || {
            let _ = black_box(request.with("fragment_id", black_box("42")));
        });
    }

    emitter.install().unwrap();
    bench("global_filtered_name", 1_000_000, || {
        monotelemetry::event!("query.plan", plan = black_box(42));
    });
    bench("global_event", 1_000_000, || {
        monotelemetry::event!(
            "partition.read",
            rows = black_box(42u64),
            read_bytes = black_box(4096)
        );
    });

    let json = Emitter::builder()
        .source("service", "query")
        .sink(DiscardWriter)
        .build();
    {
        let _scope = json.scope().with("query_id", "q42").enter();
        bench("serialize_json", 200_000, || {
            monotelemetry::event!(
                "query.finished",
                outcome = "ok",
                duration_s = black_box(0.018f64),
                rows = black_box(42u64),
            );
        });

        #[derive(serde::Serialize)]
        struct Stats {
            rows: u64,
            buckets: [u32; 3],
        }

        let stats = Stats {
            rows: 42,
            buckets: [2, 3, 5],
        };
        bench("serialize_nested_serde", 200_000, || {
            monotelemetry::event!("query.finished", stats = black_box(&stats));
        });
        bench("serialize_nested_native", 200_000, || {
            let stats = black_box(&stats);
            monotelemetry::event!(
                "query.finished",
                stats = { rows: stats.rows, buckets: [stats.buckets[0], stats.buckets[1], stats.buckets[2]] },
            );
        });
    }
}
