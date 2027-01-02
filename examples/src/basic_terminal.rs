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

use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::event;
use monotelemetry::sink::FilterSink;
use monotelemetry::sink::TerminalSink;
use serde::Serialize;

#[derive(Serialize)]
struct Stats {
    rows: u64,
    read_bytes: u64,
}

fn main() {
    let emitter = Emitter::builder()
        .source("service", "query")
        .source("service_instance_id", "api-0")
        .sink(FilterSink::by_name(TerminalSink::new(), |name| {
            name != "query.plan"
        }))
        .build();
    let _output = Scope::bind(emitter);

    let query = monotelemetry::Context::current()
        .with("tenant_id", "acme")
        .with("query_id", "q42");
    let _query = Scope::bind(query);
    let started = Instant::now();
    event!("query.started", route = "/queries/{id}");
    event!("query.plan", plan = format_args!("scan {}", 7));
    event!(
        "storage.retry",
        attempt = 1,
        error = serde_json::json!({"type": "Timeout", "retryable": true}),
    );
    let stats = Stats {
        rows: 1024,
        read_bytes: 8192,
    };
    event!(
        "query.finished",
        outcome = "ok",
        duration_s = started.elapsed().as_secs_f64(),
        stats,
        http = serde_json::json!({"method": "GET", "status": 200u16}),
    );
}
