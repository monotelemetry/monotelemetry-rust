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

use std::future::pending;
use std::future::poll_fn;
use std::task::Poll;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::TraceContext;
use monotelemetry::TraceIdSink;
use monotelemetry::propagation;
use monotelemetry_test::Recorder;

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

#[tokio::test]
async fn request_scope_carries_baggage_properties_and_trace_separately() {
    let plain = Recorder::default();
    let mapped = Recorder::default();
    let app = Emitter::builder()
        .sink(plain.clone())
        .sink(TraceIdSink::new(mapped.clone()))
        .build();
    let request = propagation::extract(&app.scope(), |name| {
        match name {
            "baggage" => Some("post_id=P42;flag,trace_id=custom,traceparent=local"),
            "traceparent" => Some(PARENT),
            "tracestate" => Some("vendor=x"),
            _ => None,
        }
        .map(str::as_bytes)
        .into_iter()
    });
    let task = {
        let _guard = request.enter();
        assert_eq!(Context::current().get("post_id"), Some("P42"));
        let _user = Scope::current().with("user_id", "U7").enter();
        async {
            monotelemetry::event!("comment.posted");
            let scope = Scope::current();
            let headers = propagation::inject(&scope, |_| std::iter::empty());
            assert_eq!(
                headers.iter().collect::<Vec<_>>(),
                [
                    (
                        "baggage",
                        "post_id=P42;flag,trace_id=custom,traceparent=local,user_id=U7",
                        true
                    ),
                    ("traceparent", PARENT, false),
                    ("tracestate", "vendor=x", true),
                ]
            );
            let trace = scope.trace_context().unwrap();
            assert_eq!(trace.traceparent(), PARENT);
            assert_eq!(trace.tracestate(), Some("vendor=x"));
        }
        .in_current_scope()
    };
    tokio::spawn(task).await.unwrap();
    let raw = plain.take();
    let enriched = mapped.take();
    assert_eq!(raw[0].context.get("trace_id"), Some("custom"));
    assert_eq!(raw[0].context.get("traceparent"), Some("local"));
    assert_eq!(enriched[0].context.get("trace_id"), Some("custom"));
    assert_eq!(enriched[0].context.get("post_id"), Some("P42"));
    assert!(Context::current().is_empty());
    assert!(Scope::current().trace_context().is_none());
}

#[test]
fn trace_id_sink_reads_the_explicit_event_scope() {
    let output = Recorder::default();
    let app = Emitter::builder()
        .sink(TraceIdSink::new(output.clone()))
        .build();
    let base = app.scope();
    let other = PARENT.replace("4bf9", "cccc");
    let remote = base.with_trace_context(TraceContext::from_headers(&other, None).unwrap());
    let _guard = base
        .with_trace_context(TraceContext::from_headers(PARENT, None).unwrap())
        .enter();
    remote.emit("other", monotelemetry::Body::default);
    base.emit("local", monotelemetry::Body::default);
    {
        let _inner = Scope::current().with("trace_id", "").enter();
        monotelemetry::event!("explicit");
    }
    monotelemetry::event!("current");
    let events = output.take();
    assert_eq!(events[0].context.get("trace_id"), Some(&other[3..35]));
    assert_eq!(events[1].context.get("trace_id"), None);
    assert_eq!(events[2].context.get("trace_id"), Some(""));
    assert_eq!(events[3].context.get("trace_id"), Some(&PARENT[3..35]));
}

#[tokio::test]
async fn cancellation_runs_cleanup_in_the_original_scope() {
    struct Cleanup;
    impl Drop for Cleanup {
        fn drop(&mut self) {
            monotelemetry::event!("cleanup");
        }
    }
    let output = Recorder::default();
    let app = Emitter::builder()
        .sink(TraceIdSink::new(output.clone()))
        .build();
    let inner = app
        .scope()
        .with("id", "inner")
        .with_trace_context(TraceContext::from_headers(PARENT, None).unwrap());
    let mut child = Box::pin(
        async {
            let _guard = Cleanup;
            pending::<()>().await;
        }
        .in_scope(inner),
    );
    poll_fn(|cx| {
        assert!(child.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    let _outer = Context::new().with("id", "outer").bind();
    drop(child);
    let events = output.take();
    assert_eq!(events[0].context.get("id"), Some("inner"));
    assert_eq!(events[0].context.get("trace_id"), Some(&PARENT[3..35]));
    assert_eq!(Context::current().get("id"), Some("outer"));
}
