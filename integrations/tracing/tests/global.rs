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
use monotelemetry_test::Recorder;
use tracing_log::LogTracer;

#[test]
fn name_filters_skip_log_evaluation_and_filter_spans_only_at_close() {
    LogTracer::init().unwrap();
    monotelemetry_tracing::install().unwrap();
    assert!(!tracing::event_enabled!(tracing::Level::INFO));
    let memory = Recorder::default();
    let emitter = Emitter::builder()
        .source("service", "api")
        .sink(FilterSink::by_event(
            FilterSink::by_name(memory.clone(), |name| matches!(name, "retry" | "log")),
            |event| {
                let _span = tracing::info_span!("filter").entered();
                tracing::warn!(target: "storage", "filtering");
                matches!(
                    event.source.get("component").and_then(|v| v.as_str()),
                    Some("storage" | "storage::retry")
                ) && matches!(
                    event.body.get("level").and_then(|v| v.as_str()),
                    Some("warn")
                )
            },
        ))
        .build();
    {
        let _emitter = Scope::bind(emitter);
        let _scope = Scope::bind(Context::current().with("request_id", "req-42"));
        let session = tracing::info_span!("session", tenant = "acme");
        assert!(!session.is_disabled());
        let _session = session.entered();
        let mut evaluations = 0;
        tracing::info!(name: "read", target: "storage", n = { evaluations += 1; evaluations });
        assert_eq!(evaluations, 0);
        tracing::debug!(name: "retry", target: "storage", n = { evaluations += 1; evaluations });
        tracing::warn!(name: "retry", target: "other", n = { evaluations += 1; evaluations });
        tracing::warn!(name: "retry", target: "storage", attempt = 2, "retry");
        assert_eq!(evaluations, 2);
        assert!(log::log_enabled!(target: "other", log::Level::Trace));
        assert!(log::log_enabled!(target: "storage", log::Level::Warn));
        assert!(log::log_enabled!(target: "storage::retry", log::Level::Warn));
        log::warn!(target: "storage::retry", "reconnect");
    }
    let events = memory.take();
    assert_eq!(events.len(), 2);
    for event in &events {
        assert_eq!(event.source.get("service").unwrap(), "api");
        assert_eq!(event.context.get("request_id"), Some("req-42"));
        assert_eq!(event.body.get("level").unwrap(), "warn");
        assert!(!event.body.contains_key("tenant"));
        let line = event
            .source
            .get("code_location")
            .and_then(|v| v.as_str())
            .unwrap()
            .strip_prefix(concat!(file!(), ":"))
            .unwrap();
        assert!(line.parse::<u32>().is_ok());
        assert!(!event.body.contains_key("code.file.path"));
        assert!(!event.body.contains_key("code.line.number"));
        assert!(!event.body.contains_key("target"));
        assert!(!event.body.contains_key("callsite"));
    }
    assert_eq!(events[0].name, "retry");
    assert_eq!(events[0].source.get("component").unwrap(), "storage");
    assert_eq!(events[1].name, "log");
    assert_eq!(events[1].source.get("component").unwrap(), "storage::retry");
    assert_eq!(events[0].body.get("attempt").unwrap(), 2);
    assert_eq!(events[0].body.get("message").unwrap(), "retry");
    assert_eq!(events[1].body.get("message").unwrap(), "reconnect");
}
