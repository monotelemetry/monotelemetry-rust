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

use std::convert::Infallible;
use std::future::pending;
use std::future::poll_fn;
use std::task::Poll;

use baggage::Baggage;
use http::Request;
use http::Response;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::event::Body;
use monotelemetry::scope::TraceContext;
use monotelemetry::sink::TraceIdSink;
use monotelemetry_test::Recorder;
use tower::Layer;
use tower::ServiceExt;

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

async fn receive(local: Scope, baggage: &[&[u8]]) -> Scope {
    let handler = tower::service_fn(|_: Request<()>| async {
        let mut response = Response::new(String::new());
        response.extensions_mut().insert(Scope::current());
        Ok::<_, Infallible>(response)
    });
    let service = monotelemetry_tower::server_layer()
        .with_scope(local)
        .layer(handler);
    let mut request = Request::builder()
        .header("traceparent", PARENT)
        .header("tracestate", "vendor=x");
    for &value in baggage {
        request = request.header("baggage", value);
    }
    let mut response = service.oneshot(request.body(()).unwrap()).await.unwrap();
    response.extensions_mut().remove::<Scope>().unwrap()
}

#[tokio::test]
async fn extraction_preserves_local_properties_and_treats_trace_names_as_ordinary_keys() {
    let local = Baggage::from_header("tenant=verified;local").unwrap();
    let scope = receive(
        Scope::default().with_context(local.clone().into()),
        &[
            b"tenant=supplied;remote,region=east,traceparent=a,tracestate=b",
            b"region=west;preferred,trace_id=c,span_id=d,trace_flags=e",
            b"traceId=f,spanId=g,traceFlags=h",
        ],
    )
    .await;
    let _guard = scope.enter();
    let mut request = Request::new(());
    monotelemetry_tower::inject_request(&mut request);
    assert_eq!(
        request.headers()["baggage"],
        "tenant=verified;local,region=west;preferred,traceparent=a,tracestate=b,trace_id=c,span_id=d,trace_flags=e,traceId=f,spanId=g,traceFlags=h"
    );
    assert_eq!(local.to_header().unwrap(), "tenant=verified;local");
    assert_eq!(request.headers()["traceparent"], PARENT);
}

#[tokio::test]
async fn oversized_baggage_leaves_local_fields_and_trace_propagation_independent() {
    let local = Scope::default().with("region", "west");
    let remaining = "x=1,".repeat(62) + "k=v";
    let first = b"start=ok";
    let full = receive(local.clone(), &[first, remaining.as_bytes()]).await;
    assert_eq!(full.get("k"), Some("v"));
    let oversized = receive(local.clone(), &[first, remaining.as_bytes(), b"x=x"]).await;
    assert_eq!(oversized.context(), local.context());
    {
        let _guard = oversized.enter();
        let existing = "a=1,".repeat(baggage::MAX_MEMBERS) + "b=2";
        let mut request = Request::builder()
            .header("baggage", &existing)
            .body(())
            .unwrap();
        monotelemetry_tower::inject_request(&mut request);
        assert_eq!(request.headers()["baggage"], existing);
        assert_eq!(request.headers()["traceparent"], PARENT);
        assert_eq!(request.headers()["tracestate"], "vendor=x");
    }
    let tail = format!("x={}", "a".repeat(baggage::MAX_BYTES - first.len() - 3));
    let full = receive(local.clone(), &[first, tail.as_bytes()]).await;
    assert_eq!(full.get("start"), Some("ok"));
    let oversized = receive(local.clone(), &[first, format!("{tail}x").as_bytes()]).await;
    assert_eq!(oversized.context(), local.context());
    let malformed = receive(local, &[b"bad=\xff,ok=yes"]).await;
    assert_eq!(malformed.get("ok"), Some("yes"));
}

#[tokio::test]
async fn request_scope_carries_baggage_properties_and_trace_separately() {
    let plain = Recorder::default();
    let mapped = Recorder::default();
    let app = Emitter::builder()
        .sink(plain.clone())
        .sink(TraceIdSink::new(mapped.clone()))
        .build();
    let request = receive(
        app.scope(),
        &[b"post_id=P42;flag,trace_id=custom,traceparent=local"],
    )
    .await;
    let task = {
        let _guard = request.enter();
        assert_eq!(Scope::current().get("post_id"), Some("P42"));
        let _user = Scope::current().with("user_id", "U7").enter();
        async {
            monotelemetry::event!("comment.posted");
            let scope = Scope::current();
            let mut request = Request::new(());
            monotelemetry_tower::inject_request(&mut request);
            let headers = request.headers();
            assert_eq!(
                headers["baggage"],
                "post_id=P42;flag,trace_id=custom,traceparent=local,user_id=U7"
            );
            assert!(headers["baggage"].is_sensitive());
            assert_eq!(headers["traceparent"], PARENT);
            assert!(!headers["traceparent"].is_sensitive());
            assert_eq!(headers["tracestate"], "vendor=x");
            assert!(headers["tracestate"].is_sensitive());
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
    assert!(Scope::current().context().is_empty());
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
    remote.emit("other", Body::default);
    base.emit("local", Body::default);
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
    assert_eq!(Scope::current().get("id"), Some("outer"));
}
