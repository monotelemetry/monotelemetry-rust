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
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

use baggage::Baggage;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry_propagation::Propagator;
use monotelemetry_propagation::TraceIdSink;
use monotelemetry_test::Recorder;

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

#[test]
fn standalone_context_is_visible_before_an_emitter_exists() {
    let outer = Context::new().with("user_id", "U7").bind();
    assert_eq!(Scope::current().context(), &Context::current());
    let events = Recorder::default();
    let emitter = Emitter::builder().sink(events.clone()).build();
    monotelemetry::event!(emitter, "bound");
    let inner = emitter.scope().with("user_id", "U8").enter();
    drop(outer);
    assert_eq!(Context::current().get("user_id"), Some("U8"));
    monotelemetry::event!("inside");
    drop(inner);
    assert!(Context::current().is_empty());
    let events = events.take();
    assert_eq!(events[0].context.get("user_id"), Some("U7"));
    assert_eq!(events[1].context.get("user_id"), Some("U8"));
}

#[test]
fn unwind_and_out_of_order_drop_restore_each_live_binding() {
    let events = Recorder::default();
    let service = Emitter::builder().sink(events.clone()).build();
    let base = Context::new().with("id", "base").bind();
    let outer = service.scope().with("id", "service").enter();
    let inner = Context::current().with("id", "lib").bind();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let _guard = Scope::current().with("id", "unwind").enter();
        assert_eq!(Context::current().get("id"), Some("unwind"));
        panic!("unwind");
    }));
    assert!(result.is_err());
    assert_eq!(Scope::current().get("id"), Some("lib"));
    monotelemetry::event!("lib");
    drop(outer);
    assert_eq!(Scope::current().get("id"), Some("lib"));
    monotelemetry::event!("no_route");
    drop(inner);
    assert_eq!(Context::current().get("id"), Some("base"));
    drop(base);
    assert!(Context::current().is_empty());
    assert_eq!(events.take().len(), 1);
}

#[tokio::test]
async fn capture_and_restore_all_three_without_mixing_wire_fields() {
    let logs = Recorder::default();
    let audit_logs = Recorder::default();
    let main = Emitter::builder()
        .source("service", "api")
        .sink(logs.clone())
        .build();
    let audit = Emitter::builder()
        .source("service", "audit")
        .sink(TraceIdSink::new(audit_logs.clone()))
        .build();
    let propagator = Propagator::new();
    let request = propagator.extract(&main.scope(), ["user_id=U7"], Some(PARENT), Some("k=v"));
    let task = {
        let _scope = request.enter();
        assert_eq!(Context::current().get("user_id"), Some("U7"));
        let _guard = Context::current().with("post_id", "P42").bind();
        async move {
            tokio::task::yield_now().await;
            let current = Scope::current();
            assert_eq!(current.context(), &Context::current());
            assert_eq!(current.get("post_id"), Some("P42"));
            let out = Propagator::new().inject(&current);
            assert_eq!(out.baggage.as_deref(), Some("post_id=P42,user_id=U7"));
            assert_eq!(out.traceparent.as_deref(), Some(PARENT));
            assert_eq!(out.tracestate.as_deref(), Some("k=v"));
            monotelemetry::event!(audit, "audit");
            {
                let _emitter = audit.bind();
                monotelemetry::event!("local");
            }
            monotelemetry::event!("main");
        }
        .in_current_scope()
    };
    assert!(Context::current().is_empty());
    tokio::spawn(task).await.unwrap();
    let plain = logs.take();
    assert_eq!(plain.len(), 1);
    assert_eq!(plain[0].source["service"], "api");
    assert_eq!(plain[0].context.len(), 2);
    let enriched = audit_logs.take();
    assert_eq!(enriched.len(), 2);
    for event in enriched {
        assert_eq!(event.source["service"], "audit");
        assert_eq!(event.context.len(), 3);
        assert_eq!(event.context.get("trace_id"), Some(&PARENT[3..35]));
        assert_eq!(event.context.get("post_id"), Some("P42"));
    }
    assert!(Scope::current().context().is_empty());
    assert!(propagator.inject(&Scope::current()).traceparent.is_none());
}

#[tokio::test]
async fn cancelled_task_cleanup_sees_its_original_baggage_and_trace() {
    struct Cleanup;
    impl Drop for Cleanup {
        fn drop(&mut self) {
            assert_eq!(Context::current().get("id"), Some("inner"));
            monotelemetry::event!("drop");
        }
    }
    let records = Recorder::default();
    let app = Emitter::builder()
        .sink(TraceIdSink::new(records.clone()))
        .build();
    let scope = Propagator::new().extract(&app.scope(), ["id=inner"], Some(PARENT), None);
    let mut child = Box::pin(
        async {
            let _guard = Cleanup;
            pending::<()>().await;
        }
        .in_scope(scope),
    );
    std::future::poll_fn(|cx| {
        assert!(child.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    let _outer = Context::new().with("id", "outer").bind();
    drop(child);
    assert_eq!(Context::current().get("id"), Some("outer"));
    assert_eq!(
        records.take()[0].context.get("trace_id"),
        Some(&PARENT[3..35])
    );
}

#[test]
fn filtering_and_local_precedence_preserve_only_matching_properties() {
    let local = Scope::default().with("user_id", "local");
    let prop = Propagator::new();
    let scoped = prop.extract(
        &local,
        ["post_id=P42;origin=edge;flag,user_id=remote;source=x,trace_id=X;flag"],
        None,
        None,
    );
    assert_eq!(scoped.context().get("post_id"), Some("P42"));
    assert_eq!(scoped.context().get("user_id"), Some("local"));
    assert_eq!(scoped.context().get("trace_id"), None);
    let headers = prop.inject(&scoped.with("trace_id", "X"));
    assert_eq!(
        headers.baggage.as_deref(),
        Some("post_id=P42;origin=edge;flag,user_id=local")
    );
    let changed = scoped.with("post_id", "P43");
    assert_eq!(
        prop.inject(&changed).baggage.as_deref(),
        Some("post_id=P43,user_id=local")
    );
    let nested = scoped.with("a", "1").with("b", "2").with("post_id", "P44");
    assert_eq!(
        Baggage::from(nested.context().clone()).properties("post_id"),
        Some([].as_slice())
    );
}

#[tokio::test]
async fn binding_only_context_does_not_install_an_emitter_or_a_trace() {
    let logs = Recorder::default();
    let app = Emitter::builder().sink(logs.clone()).build();
    let scope = Propagator::new().extract(&app.scope(), ["id=X"], Some(PARENT), None);
    let task = {
        let _scope = scope.enter();
        async {
            tokio::task::yield_now().await;
            assert_eq!(Scope::current().get("id"), Some("X"));
            assert!(Scope::current_if_enabled().is_none());
            assert!(
                Propagator::new()
                    .inject(&Scope::current())
                    .traceparent
                    .is_none()
            );
            monotelemetry::event!("no_emitter");
        }
        .in_scope(Scope::default().with_context(Context::current()))
    };
    tokio::spawn(task).await.unwrap();
    assert!(logs.take().is_empty());
}

#[tokio::test]
async fn replacing_only_context_keeps_the_current_emitter_and_trace() {
    let logs = Recorder::default();
    let app = Emitter::builder()
        .sink(TraceIdSink::new(logs.clone()))
        .build();
    let request = Propagator::new().extract(&app.scope(), ["id=parent"], Some(PARENT), None);
    async {
        async {
            tokio::task::yield_now().await;
            monotelemetry::event!("inner");
        }
        .in_scope(Scope::current().with_context(Baggage::from_header("id=child;flag").into()))
        .await;
        monotelemetry::event!("outer");
    }
    .in_scope(request)
    .await;
    let events = logs.take();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].context.get("id"), Some("child"));
    assert_eq!(events[1].context.get("id"), Some("parent"));
    for event in events {
        assert_eq!(event.context.get("trace_id"), Some(&PARENT[3..35]));
    }
    assert!(Context::current().is_empty());
}

#[test]
fn wire_limits_skip_unencodable_members_and_reject_oversized_input() {
    let prop = Propagator::new();
    let scope = Scope::default().with_context(
        Baggage::from_header("z=a=b;flag;origin=one=two")
            .with("bad key", "local")
            .with("a", " ".repeat(baggage::MAX_BYTES / 2))
            .with("b", "x".repeat(baggage::MAX_BYTES - 1))
            .with("c", "=".repeat(baggage::MAX_BYTES / 2))
            .into(),
    );
    let header = prop.inject(&scope).baggage.unwrap();
    assert_eq!(header, "z=a%3Db;flag;origin=one=two");
    let restored = prop.extract(&Scope::default(), [header.as_str()], None, None);
    assert_eq!(
        restored.context(),
        &Context::from(Baggage::from_header("z=a=b;flag;origin=one=two"))
    );

    let first = format!("a={}", "x".repeat(baggage::MAX_BYTES - 5));
    let local = Scope::default().with("user", "local");
    let exact = prop.extract(&local, [first.as_str(), "b="], None, None);
    assert_eq!(exact.get("b"), Some(""));
    let overflow = prop.extract(&local, [first.as_str(), "b=1"], None, None);
    assert_eq!(overflow.context(), local.context());

    let oversized = (0..=baggage::MAX_MEMBERS)
        .map(|i| (format!("k{i}"), "1"))
        .collect();
    let full = prop.inject(&local.with_context(oversized)).baggage.unwrap();
    assert_eq!(full.split(',').count(), baggage::MAX_MEMBERS);
    let overflow = prop.extract(&local, [full.as_str(), "k0=duplicate"], None, None);
    assert_eq!(overflow.context(), local.context());
}

#[test]
fn percent_escapes_round_trip_and_malformed_members_leave_their_neighbors_intact() {
    let prop = Propagator::new();
    let request = Scope::default()
        .with("progress", "100% done")
        .with("id", "P42");
    let headers = prop.inject(&request);
    assert_eq!(
        headers.baggage.as_deref(),
        Some("id=P42,progress=100%25%20done")
    );
    let restored = prop.extract(&Scope::default(), headers.baggage.as_deref(), None, None);
    assert_eq!(restored.context(), request.context());

    let partial = prop.extract(
        &Scope::default(),
        ["progress=100%%20done,id=P42;origin=edge"],
        None,
        None,
    );
    assert_eq!(
        partial.context(),
        &Context::from(Baggage::from_header("id=P42;origin=edge"))
    );
}

#[test]
fn properties_follow_inherited_fields_only() {
    let prop = Propagator::new().trace_context(false);
    let header = "post_id=P42;origin=edge;flag;tag=a%3Bb;tag=,user_id=U7;vendor=a=b";
    let events = Recorder::default();
    let app = Emitter::builder().sink(events.clone()).build();
    let request = prop.extract(&app.scope(), [header], None, None);
    {
        let _scope = request.enter();
        monotelemetry::event!("comment.posted");
    }
    let record = events.take().pop().unwrap();
    let plain = Context::new().with("post_id", "P42").with("user_id", "U7");
    assert_eq!(record.context, plain);
    assert_eq!(format!("{:?}", record.context), format!("{plain:?}"));
    for value in ["P42", "P43"] {
        let child = request.with("post_id", value);
        assert_eq!(
            prop.inject(&child).baggage,
            Some(format!("post_id={value},user_id=U7;vendor=a=b"))
        );
    }
    let nested = prop.extract(&request, ["post_id=P9;other,extra=1;flag"], None, None);
    assert_eq!(
        prop.inject(&nested).baggage,
        Some(format!("extra=1;flag,{header}"))
    );
    assert_eq!(prop.inject(&request).baggage.as_deref(), Some(header));
}

#[test]
fn property_validation_and_budget() {
    let prop = Propagator::new();
    let local = Scope::default();
    let raw = "a=1;old,b=2; flag ; k = v ,c=3;bad name,d=4;q=%ZZ,e=5;x=bad\nvalue";
    let request = prop.extract(&local, [raw, "a=2,b=3;"], None, None);
    assert_eq!(
        prop.inject(&request).baggage.as_deref(),
        Some("a=2,b=2;flag;k=v")
    );
    let raw = format!("a=1;v={}", "x".repeat(baggage::MAX_BYTES - 6));
    let request = prop.extract(&local, [raw.as_str()], None, None);
    assert_eq!(prop.inject(&request).baggage.as_deref(), Some(raw.as_str()));
    let oversized = raw + "x";
    assert!(
        prop.extract(&local, [oversized.as_str()], None, None)
            .context()
            .is_empty()
    );
}
