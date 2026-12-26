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

use baggage::Baggage;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry_test::Recorder;

#[test]
fn global_emitter_does_not_capture_the_installing_threads_context() {
    let log = Recorder::default();
    let app = Emitter::builder().sink(log.clone()).build();
    let request = Context::from(Baggage::from_header("user_id=U7;origin=edge;flag"));
    {
        let _guard = request.bind();
        app.install().unwrap();
        assert_eq!(Scope::current().context(), &request);
        monotelemetry::event!("inside");
    }
    monotelemetry::event!("outside");
    std::thread::spawn(|| monotelemetry::event!("thread"))
        .join()
        .unwrap();
    let events = log.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].context, request);
    assert_eq!(
        serde_json::to_value(&events[0]).unwrap()["context"],
        serde_json::json!({"user_id":"U7"})
    );
    assert!(events[1].context.is_empty());
    assert!(events[2].context.is_empty());
}
