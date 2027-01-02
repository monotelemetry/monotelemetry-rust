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

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::pending;
use std::future::poll_fn;
use std::task::Poll;

use http::Request;
use http::Response;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::event::Body;
use monotelemetry_core::dispatch;
use monotelemetry_test::Recorder;
use monotelemetry_tracecontext::TraceIdSink;
use propagation::Protocols;
use tower::Layer;
use tower::ServiceExt;

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

async fn receive(local: Scope, baggage: &[&[u8]]) -> Scope {
    let handler = tower::service_fn(|_: Request<()>| async {
        let mut response = Response::new(String::new());
        response.extensions_mut().insert(Scope::current());
        Ok::<_, Infallible>(response)
    });
    let service = propagation_tower::server_layer().layer(handler);
    let mut request = Request::builder()
        .header("traceparent", PARENT)
        .header("tracestate", "vendor=x");
    for &value in baggage {
        request = request.header("baggage", value);
    }
    let mut response = service
        .oneshot(request.body(()).unwrap())
        .in_scope(local)
        .await
        .unwrap();
    response.extensions_mut().remove::<Scope>().unwrap()
}

#[tokio::test]
async fn extraction_preserves_local_properties_and_treats_trace_names_as_ordinary_keys() {
    let local = Protocols::default().receive(&Scope::default(), |k| {
        (k == "baggage").then_some("tenant=verified;local".as_bytes())
    });
    let scope = receive(
        local.clone(),
        &[
            b"tenant=supplied;remote,region=east,traceparent=a,tracestate=b",
            b"region=west;preferred,trace_id=c,span_id=d,trace_flags=e",
            b"traceId=f,spanId=g,traceFlags=h",
        ],
    )
    .await;
    let _guard = scope.enter();
    let mut request = Request::new(());
    propagation_tower::client_layer().inject_request(&mut request);
    assert_eq!(
        request.headers()["baggage"],
        "tenant=verified;local,region=west;preferred,traceparent=a,tracestate=b,trace_id=c,span_id=d,trace_flags=e,traceId=f,spanId=g,traceFlags=h"
    );
    assert_eq!(
        Protocols::default().inject(&local, |_| None)[0].1,
        "tenant=verified;local"
    );
    assert_eq!(request.headers()["traceparent"], PARENT);
}

#[tokio::test]
async fn oversized_baggage_leaves_local_fields_and_trace_propagation_independent() {
    let local = Scope::default().with(Context::default().with("region", "west"));
    let remaining = "x=1,".repeat(62) + "k=v";
    let first = b"start=ok";
    let full = receive(local.clone(), &[first, remaining.as_bytes()]).await;
    assert_eq!(Context::from_scope(&full).get("k"), Some("v"));
    let oversized = receive(local.clone(), &[first, remaining.as_bytes(), b"x=x"]).await;
    assert_eq!(Context::from_scope(&oversized), Context::from_scope(&local));
    {
        let _guard = oversized.enter();
        let existing = "a=1,".repeat(baggage::MAX_MEMBERS) + "b=2";
        let mut request = Request::builder()
            .header("baggage", &existing)
            .body(())
            .unwrap();
        propagation_tower::client_layer().inject_request(&mut request);
        assert_eq!(request.headers()["baggage"], existing);
        assert_eq!(request.headers()["traceparent"], PARENT);
        assert_eq!(request.headers()["tracestate"], "vendor=x");
    }
    let tail = format!("x={}", "a".repeat(baggage::MAX_BYTES - first.len() - 3));
    let full = receive(local.clone(), &[first, tail.as_bytes()]).await;
    assert_eq!(Context::from_scope(&full).get("start"), Some("ok"));
    let oversized = receive(local.clone(), &[first, format!("{tail}x").as_bytes()]).await;
    assert_eq!(Context::from_scope(&oversized), Context::from_scope(&local));
    let malformed = receive(local, &[b"bad=\xff,ok=yes"]).await;
    assert_eq!(Context::from_scope(&malformed).get("ok"), Some("yes"));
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
        Scope::current().with(app),
        &[b"post_id=P42;flag,trace_id=custom,traceparent=local"],
    )
    .await;
    let task = {
        let _guard = request.enter();
        assert_eq!(Context::current().get("post_id"), Some("P42"));
        let _user = Scope::bind(Context::current().with("user_id", "U7"));
        async {
            monotelemetry::event!("comment.posted");
            let mut request = Request::new(());
            propagation_tower::client_layer().inject_request(&mut request);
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
    assert!(
        Protocols::default()
            .inject(&Scope::current(), |_| None)
            .is_empty()
    );
}

#[test]
fn trace_id_sink_reads_the_scope_saved_at_prepare() {
    let output = Recorder::default();
    let app = Emitter::builder()
        .sink(TraceIdSink::new(output.clone()))
        .build();
    let base = Scope::current().with(app);
    let other = PARENT.replace("4bf9", "cccc");
    let remote = Protocols::default().receive(&base, |name| {
        (name == "traceparent").then_some(other.as_bytes())
    });
    let _guard = Protocols::default()
        .receive(&base, |name| {
            (name == "traceparent").then_some(PARENT.as_bytes())
        })
        .enter();
    let pending = {
        let _scope = remote.enter();
        dispatch::prepare("other").unwrap()
    };
    pending.emit(|_, _| Body::default());
    {
        let _scope = base.enter();
        monotelemetry::event!("local");
    }
    {
        let _inner = Scope::bind(Context::current().with("trace_id", ""));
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
    let inner = Protocols::default().receive(
        &Scope::current()
            .with(app)
            .with(Context::current().with("id", "inner")),
        |name| (name == "traceparent").then_some(PARENT.as_bytes()),
    );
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
    let _outer = Scope::bind(Context::current().with("id", "outer"));
    drop(child);
    let events = output.take();
    assert_eq!(events[0].context.get("id"), Some("inner"));
    assert_eq!(events[0].context.get("trace_id"), Some(&PARENT[3..35]));
    assert_eq!(Context::current().get("id"), Some("outer"));
}

#[tokio::test]
async fn captured_and_ambient_routes_are_independent() {
    let left = Recorder::default();
    let right = Recorder::default();
    let a = Emitter::builder().sink(left.clone()).build();
    let b = Emitter::builder()
        .sink(TraceIdSink::new(right.clone()))
        .build();
    let saved = receive(Scope::current().with(a), &[b"project_id=P7"]).await;
    let _another = Scope::bind(Context::current().with("project_id", "other"));
    assert_eq!(
        Context::from_scope(&Scope::current().with(b.clone())).get("project_id"),
        Some("other")
    );
    let routed = {
        let _guard = saved.enter();
        let child = Scope::current()
            .with(b.clone())
            .with(Context::current().with("file_id", "F42"));
        assert_eq!(Context::from_scope(&child).get("project_id"), Some("P7"));
        {
            let _b = Scope::bind(b.clone());
            monotelemetry::event!("bound");
        }
        monotelemetry::event!(b, "explicit");
        monotelemetry::event!("restored");
        child
    };
    tokio::spawn(async { monotelemetry::event!("in_task") }.in_scope(routed))
        .await
        .unwrap();
    assert_eq!(Context::current().get("project_id"), Some("other"));
    let original = left.take();
    let routed = right.take();
    assert_eq!(original.len(), 1);
    assert_eq!(original[0].name, "restored");
    assert!(original[0].context.get("trace_id").is_none());
    assert_eq!(routed.len(), 3);
    for e in &routed {
        assert_eq!(e.context.get("trace_id"), Some(&PARENT[3..35]));
        assert_eq!(e.context.get("project_id"), Some("P7"));
    }
    assert_eq!(routed[2].context.get("file_id"), Some("F42"));
}

#[test]
fn missing_or_invalid_parent_clears_the_trace_but_keeps_the_request_fields() {
    let base = Protocols::default().receive(
        &Scope::default().with(Context::default().with("region", "eu")),
        |name| match name {
            "traceparent" => Some(PARENT.as_bytes()),
            "tracestate" => Some("vendor=old".as_bytes()),
            _ => None,
        },
    );
    for parent in [None, Some("bad".as_bytes())] {
        let request = Protocols::default().receive(&base, |name| match name {
            "traceparent" => parent,
            "baggage" => Some("region=us,file_id=F42".as_bytes()),
            _ => None,
        });
        let _guard = request.enter();
        let mut outgoing = Request::new(());
        propagation_tower::client_layer().inject_request(&mut outgoing);
        assert_eq!(outgoing.headers()["baggage"], "region=eu,file_id=F42");
        assert!(!outgoing.headers().contains_key("traceparent"));
        assert!(!outgoing.headers().contains_key("tracestate"));
    }
    let headers: HashMap<_, _> = Protocols::default()
        .inject(&base, |_| None)
        .into_iter()
        .collect();
    assert_eq!(headers["traceparent"], PARENT);
    assert_eq!(headers["tracestate"], "vendor=old");
}

#[test]
fn custom_transport_preserves_properties_and_never_mixes_trace_headers() {
    let incoming = Protocols::default().receive(&Scope::default(), |name| match name {
        "baggage" => Some("region=us;edge,file_id=F42;tag=hot".as_bytes()),
        "traceparent" => Some(PARENT.as_bytes()),
        "tracestate" => Some("vendor=first".as_bytes()),
        _ => None,
    });
    let mut outgoing = HashMap::from([
        ("baggage", "region=eu;local".to_owned()),
        ("tracestate", "vendor=other".to_owned()),
    ]);
    for (name, value) in
        Protocols::default().inject(&incoming, |key| outgoing.get(key).map(String::as_bytes))
    {
        outgoing.insert(name, value.into_owned());
    }
    assert_eq!(outgoing["baggage"], "region=eu;local,file_id=F42;tag=hot");
    assert_eq!(outgoing["tracestate"], "vendor=other");
    assert!(!outgoing.contains_key("traceparent"));
    assert!(
        Protocols::default()
            .inject(&incoming, |key| outgoing.get(key).map(String::as_bytes))
            .is_empty()
    );

    let forwarded: HashMap<_, _> = Protocols::default()
        .inject(&incoming, |_| None)
        .into_iter()
        .collect();
    assert_eq!(forwarded["traceparent"], PARENT);
    assert_eq!(forwarded["tracestate"], "vendor=first");
}
