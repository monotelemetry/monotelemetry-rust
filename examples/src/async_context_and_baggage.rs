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

use std::time::Instant;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::sink::TerminalSink;
use monotelemetry_test::Recorder;
use propagation::Protocols;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let output = Recorder::default();
    let gateway = Emitter::builder()
        .source("service", "gateway")
        .sink(TerminalSink::new())
        .sink(output.clone())
        .build();
    let worker = Emitter::builder()
        .source("service", "worker")
        .sink(TerminalSink::new())
        .sink(output.clone())
        .build();

    let request = Context::current()
        .with("query_id", "q42")
        .with("session_id", "s7");
    execute(Scope::new().with(worker))
        .bind(request)
        .bind(gateway)
        .await;

    let events = output.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].name, "query.started");
    assert_eq!(events[1].source.get("service").unwrap(), "worker");
    assert_eq!(events[1].context.get("query_id"), Some("q42"));
    assert_eq!(events[1].context.get("partition_id"), Some("scan-7"));
    assert_eq!(events[1].context.get("session_id"), Some("s7"));
    assert_eq!(events[2].context, events[0].context);
    assert_eq!(events[2].body.get("outcome").unwrap(), "ok");
}

async fn execute(worker: Scope) {
    let start = Instant::now();
    monotelemetry::event!("query.started");
    let current = Scope::current();
    let protocols = Protocols::default();
    let outgoing = protocols.inject(&current, |_| None);
    let remote = protocols.receive(&worker, |name| {
        outgoing
            .iter()
            .filter(move |(k, _)| *k == name)
            .map(|(_, v)| v.as_bytes())
    });
    let result = tokio::spawn(read_partition().in_scope(remote)).await;
    let outcome = if result.is_ok() { "ok" } else { "failed" };
    monotelemetry::event!(
        "query.finished",
        outcome,
        duration_s = start.elapsed().as_secs_f64()
    );
}

async fn read_partition() {
    tokio::task::yield_now().await;
    let _partition = Scope::bind(Context::current().with("partition_id", "scan-7"));
    let rows = 1024;
    let read_bytes = 8192;
    monotelemetry::event!("partition.read", rows, read_bytes);
}
