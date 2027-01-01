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
use std::time::Duration;
use std::time::Instant;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry_opentelemetry::OpenTelemetrySink;
use opentelemetry::InstrumentationScope;
use opentelemetry_sdk::logs::BatchConfigBuilder;
use opentelemetry_sdk::logs::BatchLogProcessor;
use opentelemetry_sdk::logs::InMemoryLogExporter;
use opentelemetry_sdk::logs::SdkLoggerProvider;

fn percentile(sorted_ns: &[u64], pct: f64) -> u64 {
    if sorted_ns.is_empty() {
        return 0;
    }
    let idx = ((sorted_ns.len() - 1) as f64 * pct).round() as usize;
    sorted_ns[idx.min(sorted_ns.len() - 1)]
}

fn bench_concurrent_producers(threads: usize, iters: usize) {
    let total_events = threads * iters;
    let exporter = InMemoryLogExporter::default();
    let config = BatchConfigBuilder::default()
        .with_max_queue_size(total_events + 1)
        .with_max_export_batch_size(total_events + 1)
        .with_scheduled_delay(Duration::from_secs(3600))
        .build();
    let processor = BatchLogProcessor::builder(exporter.clone())
        .with_batch_config(config)
        .build();
    let provider = SdkLoggerProvider::builder()
        .with_log_processor(processor)
        .build();
    let scope = InstrumentationScope::builder("bench").build();
    let emitter = Emitter::builder()
        .sink(OpenTelemetrySink::new(provider.clone()).with_scope(scope))
        .build();
    let request = Scope::current().with(&emitter).with(
        Context::current()
            .with("tenant_id", "acme")
            .with("request_id", "req-bench-1")
            .with("trace_id", "4bf92f3577b34da6a3ce929d0e0e4736"),
    );

    let mut all_latencies = Vec::with_capacity(threads * iters);
    let started = Instant::now();
    std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(threads);
        for _ in 0..threads {
            let request = request.clone();
            handles.push(s.spawn(move || {
                let _scope = request.enter();
                let mut local = Vec::with_capacity(iters);
                for i in 0..iters {
                    let t0 = Instant::now();
                    monotelemetry::event!(
                        "checkout.finished",
                        status = black_box(200u16),
                        duration_s = black_box(0.018f64),
                        seq = black_box(i as u64),
                    );
                    local.push(t0.elapsed().as_nanos() as u64);
                }
                local
            }));
        }
        for h in handles {
            all_latencies.extend(h.join().unwrap());
        }
    });
    let elapsed = started.elapsed();
    all_latencies.sort_unstable();
    let p50 = percentile(&all_latencies, 0.50);
    let p99 = percentile(&all_latencies, 0.99);
    let p999 = percentile(&all_latencies, 0.999);
    let throughput_m = (all_latencies.len() as f64) / elapsed.as_secs_f64() / 1e6;
    println!(
        "otlp_emit_{threads:02}t  p50={p50:5} ns  p99={p99:6} ns  p999={p999:7} ns  ({throughput_m:5.2} M ops/s)"
    );
    assert!(exporter.get_emitted_logs().unwrap().is_empty());
    provider.force_flush().unwrap();
    assert_eq!(exporter.get_emitted_logs().unwrap().len(), total_events);
    provider.shutdown().unwrap();
}

fn main() {
    bench_concurrent_producers(1, 50_000);
    bench_concurrent_producers(4, 25_000);
    bench_concurrent_producers(16, 10_000);
}
