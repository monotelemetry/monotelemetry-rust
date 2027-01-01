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
use monotelemetry::Sink;
use monotelemetry::sink::FilterSink;
use monotelemetry::sink::JsonSink;
use monotelemetry::sink::MapSink;
use monotelemetry_test::Recorder;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let all = Recorder::default();
    let audit = Recorder::default();
    let outputs: Vec<Box<dyn Sink>> = vec![
        Box::new(all.clone()),
        Box::new(JsonSink::default()),
        Box::new(FilterSink::by_name(audit.clone(), |name| {
            name == "payment.finished"
        })),
    ];
    let redacted = MapSink::new(outputs, |mut event| {
        if let Some(secret) = event.body.get_mut("authorization") {
            *secret = "[REDACTED]".into();
        }
        event
    });
    let emitter = Emitter::builder()
        .source("service", "billing")
        .sink(redacted)
        .build();
    emitter.install().unwrap();
    {
        let _scope = Context::current().with("order_id", "ord-42").bind();
        monotelemetry::event!("payment.retry", attempt = 2);
        monotelemetry::event!(
            "payment.finished",
            outcome = "ok",
            authorization = "private"
        );
    }
    emitter.shutdown().await;
    let events = all.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].body.get("authorization").unwrap(), "[REDACTED]");
    assert_eq!(audit.take(), events[1..]);
}
