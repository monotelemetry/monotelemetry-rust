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

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::sink::FilterSink;
use monotelemetry::sink::TerminalSink;

fn acquire() {
    let _span = tracing::info_span!("acquire", pool = "orders").entered();
    tracing::debug!(target: "sqlx::pool", "checking idle connections");
    tracing::warn!(name: "retry", target: "sqlx::pool", attempt = 2, "pool saturated");
}

fn main() {
    let emitter = Emitter::builder()
        .source("service", "gateway")
        .sink(FilterSink::by_event(TerminalSink::new(), |event| {
            !matches!(
                event.body.get("level").and_then(|v| v.as_str()),
                Some("debug" | "trace")
            )
        }))
        .build();
    emitter.install().unwrap();
    monotelemetry_tracing::install().unwrap();
    let _scope = Scope::bind(Context::current().with("request_id", "req-1"));
    acquire();
    monotelemetry::event!("order.started", order_id = 42);
}
