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

use monotelemetry::Emitter;
use monotelemetry::FilterSink;
use monotelemetry::Scope;
use monotelemetry::TerminalSink;
use monotelemetry_log::Translator;

fn query() {
    log::debug!(target: "db::pool", "acquired connection");
    log::info!(target: "db::query", rows = 12u64, elapsed_s = 0.042f64; "executed query");
    log::debug!(target: "db::wire", "received packet");
}

fn main() {
    let emitter = Emitter::builder()
        .source("service", "api")
        .sink(FilterSink::by_event(TerminalSink::new(), |event| {
            event.source.get("component").and_then(|v| v.as_str()) != Some("db::wire")
        }))
        .build();
    emitter.install().unwrap();
    Translator::new().install().unwrap();
    let _scope = Scope::current().with("request_id", "req-1").enter();
    query();
    monotelemetry::event!("order.loaded", order_id = 42);
}
