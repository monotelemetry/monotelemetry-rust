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
use monotelemetry_test::Recorder;

mod library {
    use monotelemetry_core::Context;
    use monotelemetry_core::Scope;
    use monotelemetry_core::dispatch;
    use monotelemetry_core::event::Body;

    pub fn record() {
        if let Some(event) = dispatch::prepare("library.called") {
            event.emit(|_, _| Body::default());
        }
    }

    pub fn call(f: impl FnOnce()) {
        let _guard = Scope::bind(Context::current().with("operation", "lookup"));
        record();
        f();
    }
}

#[test]
fn library_and_application_share_late_installation_and_nested_context() {
    library::record();
    let sink = Recorder::default();
    let _guard = Scope::bind(Context::current().with("request_id", "R7"));
    Emitter::builder()
        .sink(sink.clone())
        .build()
        .install()
        .unwrap();

    library::call(|| monotelemetry::event!("app.called"));
    library::record();

    let events = sink.take();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].name, "library.called");
    assert_eq!(events[1].name, "app.called");
    assert_eq!(events[2].name, "library.called");
    for event in &events {
        assert_eq!(event.context.get("request_id"), Some("R7"));
    }
    assert_eq!(events[0].context.get("operation"), Some("lookup"));
    assert_eq!(events[1].context.get("operation"), Some("lookup"));
    assert_eq!(events[2].context.get("operation"), None);
}
