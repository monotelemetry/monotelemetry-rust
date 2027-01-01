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
use monotelemetry::ScopedExt;
use monotelemetry::emitter::SetGlobalEmitterError;
use monotelemetry::sink::FilterSink;
use monotelemetry::sink::suppress;
use monotelemetry_test::Recorder;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn global_emitter_is_only_used_outside_explicit_scopes() {
    monotelemetry::event!("before.init");
    let global = Recorder::default();
    let local = Recorder::default();
    let scoped = Emitter::builder()
        .sink(FilterSink::by_name(local.clone(), |name| name == "setup"))
        .build();
    let app = {
        let _emitter = scoped.bind();
        let _scope = Context::current().with("request_id", "setup").bind();
        let app = monotelemetry::init("api", global.clone()).unwrap();
        assert_eq!(scoped.install(), Err(SetGlobalEmitterError));
        monotelemetry::event!("excluded.by.local");
        monotelemetry::event!("setup");
        app
    };

    {
        let _guard = Emitter::default().bind();
        let mut evaluated = false;
        monotelemetry::event!(
            "disabled",
            value = {
                evaluated = true;
                1
            }
        );
        assert!(!evaluated);
    }
    monotelemetry::event!("startup");
    let request = Context::current()
        .with("request_id", "q42")
        .attach(&Scope::current());
    async {
        tokio::spawn(async { monotelemetry::event!("background") })
            .await
            .unwrap();
        std::thread::spawn(|| monotelemetry::event!("thread"))
            .join()
            .unwrap();
        {
            let _scope = Scope::default().enter();
            monotelemetry::event!("unscoped");
            suppress(|| monotelemetry::event!("suppressed"));
        }
        monotelemetry::event!("request");
    }
    .in_scope(request)
    .await;
    monotelemetry::event!("shutdown");
    app.shutdown().await;

    let events = local.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "setup");
    assert!(!events[0].source.contains_key("service"));
    assert_eq!(events[0].context.get("request_id"), Some("setup"));
    let events = global.take();
    assert_eq!(events.len(), 6);
    for (event, name) in events.iter().zip([
        "startup",
        "background",
        "thread",
        "unscoped",
        "request",
        "shutdown",
    ]) {
        assert_eq!(event.name, name);
        assert_eq!(event.source.get("service").unwrap(), "api");
        assert_eq!(
            event.context.get("request_id"),
            (name == "request").then_some("q42")
        );
    }
}
