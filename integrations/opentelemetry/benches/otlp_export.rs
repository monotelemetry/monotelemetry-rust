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
use std::io::BufRead as _;
use std::io::BufReader;
use std::io::Read as _;
use std::io::Write as _;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use monotelemetry::Emitter;
use monotelemetry_opentelemetry::OpenTelemetrySink;
use opentelemetry::InstrumentationScope;
use opentelemetry_otlp::LogExporter;
use opentelemetry_otlp::WithExportConfig as _;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_sdk::logs::BatchConfigBuilder;
use opentelemetry_sdk::logs::BatchLogProcessor;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use prost::Message as _;

const RECORDS: usize = 32_768;

fn collect(listener: TcpListener, received: Arc<AtomicUsize>) {
    let (socket, _) = listener.accept().unwrap();
    let mut input = BufReader::new(socket);
    let mut line = String::new();
    let mut payload = Vec::new();
    loop {
        let mut len = None;
        loop {
            line.clear();
            if input.read_line(&mut line).unwrap() == 0 {
                return;
            }
            if line == "\r\n" {
                break;
            }
            if let Some((key, value)) = line.split_once(':')
                && key.eq_ignore_ascii_case("content-length")
            {
                len = Some(value.trim().parse::<usize>().unwrap());
            }
        }
        payload.resize(len.unwrap(), 0);
        input.read_exact(&mut payload).unwrap();
        let request = ExportLogsServiceRequest::decode(payload.as_slice()).unwrap();
        let count: usize = request
            .resource_logs
            .iter()
            .flat_map(|group| &group.scope_logs)
            .map(|scope| scope.log_records.len())
            .sum();
        received.fetch_add(count, Ordering::Relaxed);
        input.get_mut().write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\n\r\n",
        ).unwrap();
    }
}

fn bench(provider: &SdkLoggerProvider, received: &AtomicUsize, name: &str, emit: impl Fn(usize)) {
    let mut enqueue = [0.0; 7];
    let mut total = [0.0; 7];
    for round in 0..=total.len() {
        let start = Instant::now();
        for i in 0..RECORDS {
            emit(black_box(i));
        }
        let queued = start.elapsed();
        provider.force_flush().unwrap();
        let flushed = start.elapsed();
        assert_eq!(received.swap(0, Ordering::Relaxed), RECORDS);
        if round != 0 {
            enqueue[round - 1] = queued.as_nanos() as f64 / RECORDS as f64;
            total[round - 1] = flushed.as_nanos() as f64 / RECORDS as f64;
        }
    }
    enqueue.sort_by(f64::total_cmp);
    total.sort_by(f64::total_cmp);
    println!(
        "{name:20} enqueue={:7.2} ns/record   through_flush={:7.2} ns/record",
        enqueue[enqueue.len() / 2],
        total[total.len() / 2],
    );
}

fn main() {
    #[derive(serde::Serialize)]
    struct Detail {
        code: u64,
        route: &'static str,
        buckets: [u64; 4],
    }
    let detail = Detail {
        code: 200,
        route: "/orders/{id}",
        buckets: [4, 9, 7, 30],
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let received = Arc::new(AtomicUsize::new(0));
    let counter = received.clone();
    let collector = std::thread::spawn(move || collect(listener, counter));
    let exporter = LogExporter::builder()
        .with_http()
        .with_endpoint(format!("http://{addr}/v1/logs"))
        .build()
        .unwrap();
    let config = BatchConfigBuilder::default()
        .with_max_queue_size(RECORDS)
        .with_max_export_batch_size(1024)
        .build();
    let processor = BatchLogProcessor::builder(exporter)
        .with_batch_config(config)
        .build();
    let emitter = Emitter::builder()
        .source("service", "bench")
        .source("service_instance_id", "bench-0");
    let resource = monotelemetry_opentelemetry::resource(emitter.source_fields());
    let provider = SdkLoggerProvider::builder()
        .with_resource(resource.clone())
        .with_log_processor(processor)
        .build();
    let scope = InstrumentationScope::builder("bench").build();
    let emitter = emitter
        .sink(OpenTelemetrySink::with_scope(scope, provider.clone()).with_resource(resource))
        .build();
    let ctx = emitter
        .scope()
        .with("tenant_id", "acme")
        .with("request_id", "req-bench-1")
        .with("trace_id", "4bf92f3577b34da6a3ce929d0e0e4736");
    {
        let _scope = ctx.enter();
        bench(&provider, &received, "flat", |seq| {
            monotelemetry::event!(
                "checkout.finished",
                status = black_box(200u16),
                duration_s = black_box(0.018),
                seq
            );
        });
        bench(&provider, &received, "nested_serde", |seq| {
            monotelemetry::event!(
                "checkout.finished",
                detail = black_box(&detail),
                duration_s = black_box(0.018),
                seq
            );
        });
        bench(&provider, &received, "nested_native", |seq| {
            let detail = black_box(&detail);
            let [a, b, c, d] = detail.buckets;
            monotelemetry::event!(
                "checkout.finished",
                detail = { code: detail.code, route: detail.route, buckets: [a, b, c, d] },
                duration_s = black_box(0.018),
                seq,
            );
        });
    }
    provider.shutdown().unwrap();
    collector.join().unwrap();
}
