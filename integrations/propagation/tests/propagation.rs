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

use monotelemetry::Emitter;
use monotelemetry_propagation::Headers;
use monotelemetry_propagation::Propagator;
use monotelemetry_propagation::TraceIdSink;
use monotelemetry_propagation::TraceParent;
use monotelemetry_test::Recorder;

#[test]
fn all_eligible_fields_cross_the_boundary_and_local_values_win() {
    let prop = Propagator::new();
    let client = Emitter::builder().source("service", "api").build();
    let query = client
        .scope()
        .with("query_id", "q=1,2")
        .with("project_id", "p1");
    let headers = prop.inject(&query);
    assert_eq!(
        headers.baggage.as_deref(),
        Some("project_id=p1,query_id=q%3D1%2C2")
    );
    let memory = Recorder::default();
    let worker = Emitter::builder()
        .source("service", "worker")
        .sink(memory.clone())
        .build();
    let local = worker.scope().with("tenant_id", "verified");
    let incoming = prop.extract(
        &local,
        [
            headers.baggage.as_deref().unwrap(),
            "tenant_id=remote,other=x",
        ],
        None,
        None,
    );
    {
        let _scope = incoming.with("partition_id", "scan-7").enter();
        monotelemetry::event!("partition.read");
    }
    let events = memory.take();
    let event = &events[0];
    assert_eq!(event.source["service"], "worker");
    assert_eq!(event.context.get("query_id"), Some("q=1,2"));
    assert_eq!(event.context.get("tenant_id"), Some("verified"));
    assert_eq!(event.context.get("partition_id"), Some("scan-7"));
    assert_eq!(event.context.get("project_id"), Some("p1"));
    assert_eq!(event.context.get("other"), Some("x"));
    assert_eq!(event.context.len(), 5);
    assert_eq!(local.get("query_id"), None);
}

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

#[tokio::test]
async fn request_scope_forwards_the_pair_and_enriches_only_one_sink() {
    use monotelemetry::ScopedExt;
    let plain = Recorder::default();
    let enriched = Recorder::default();
    let local = Emitter::builder()
        .sink(plain.clone())
        .sink(TraceIdSink::new(enriched.clone()))
        .build()
        .scope()
        .with("tenant", "local");
    let prop = Propagator::new();
    let incoming = prop.extract(
        &local,
        ["post_id=P42,tenant=other,traceparent=bad,tracestate=bad,trace_id=fake,span_id=fake"],
        Some(PARENT),
        Some("vendor=x,other=y"),
    );
    let nested = incoming.with("user_id", "U7");
    let outgoing = prop.inject(&nested);
    assert_eq!(outgoing.traceparent.as_deref(), Some(PARENT));
    assert_eq!(outgoing.tracestate.as_deref(), Some("vendor=x,other=y"));
    assert_eq!(
        outgoing.baggage.as_deref(),
        Some("post_id=P42,tenant=local,user_id=U7")
    );
    let baggage_only = Propagator::new().trace_context(false);
    let scope = baggage_only.extract(&local, ["post_id=P42"], Some(PARENT), Some("vendor=x"));
    assert_eq!(scope.get("post_id"), Some("P42"));
    assert!(prop.inject(&scope).traceparent.is_none());
    assert_eq!(
        prop.clone()
            .trace_context(false)
            .inject(&nested)
            .traceparent,
        None
    );
    tokio::spawn(
        async {
            monotelemetry::event!("comment.posted");
        }
        .in_scope(nested.clone()),
    )
    .await
    .unwrap();
    nested.emit("comment.saved", monotelemetry::Fields(&[]));
    {
        let _scope = nested.with("trace_id", "explicit").enter();
        monotelemetry::event!("own");
    }
    {
        let _scope = local.enter();
        monotelemetry::event!("outside");
    }
    let raw = plain.take();
    let recorded = enriched.take();
    assert_eq!(raw.len(), 4);
    for i in 0..2 {
        assert_eq!(raw[i].context, *nested.context());
        assert_eq!(raw[i].context.len(), 3);
        assert_eq!(recorded[i].context.get("trace_id"), Some(&PARENT[3..35]));
        assert_eq!(recorded[i].context.len(), 4);
    }
    assert_eq!(recorded[2].context.get("trace_id"), Some("explicit"));
    assert_eq!(recorded[3].context.get("trace_id"), None);
}

#[test]
fn only_valid_trace_pairs_cross_the_boundary() {
    let local = monotelemetry::Scope::default();
    let prop = Propagator::new();
    for invalid in [
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
    ] {
        let scope = prop.extract(&local, [], Some(invalid), Some("k=v"));
        assert_eq!(prop.inject(&scope), Headers::default());
    }
    for invalid in ["upper=1,Upper=2", "k=v,k=x", "k=bad\r\n", "no-value"] {
        let scope = prop.extract(&local, [], Some(PARENT), Some(invalid));
        assert_eq!(prop.inject(&scope).traceparent.as_deref(), Some(PARENT));
        assert!(prop.inject(&scope).tracestate.is_none());
    }
}

#[test]
fn explicit_scope_determines_the_trace_for_the_event() {
    let records = Recorder::default();
    let local = Emitter::builder()
        .sink(TraceIdSink::new(records.clone()))
        .build()
        .scope();
    let wire = Propagator::new();
    let a = wire.extract(&local, [], Some(PARENT), None);
    let parent = PARENT.replace("4bf9", "cccc");
    let b = wire.extract(&local, [], Some(&parent), None);
    {
        let _scope = a.enter();
        b.emit("other", monotelemetry::Fields(&[]));
        local.emit("local", monotelemetry::Fields(&[]));
        monotelemetry::event!("current");
    }
    let events = records.take();
    assert_eq!(events[0].context.get("trace_id"), Some(&parent[3..35]));
    assert_eq!(events[1].context.get("trace_id"), None);
    assert_eq!(events[2].context.get("trace_id"), Some(&PARENT[3..35]));
}

#[test]
fn future_trace_version_and_vendor_state_are_opaque() {
    let wire = Propagator::new();
    let parent = format!("01-{}-extension", &PARENT[3..]);
    let state = "a=one, ,1@vendor=two";
    let local = monotelemetry::Scope::default();
    let incoming = wire.extract(&local, [], Some(&parent), Some(state));
    let out = wire.inject(&incoming);
    assert_eq!(out.traceparent.as_deref(), Some(parent.as_str()));
    assert_eq!(out.tracestate.as_deref(), Some(state));
    let incoming = wire.extract(&local, [], Some(&parent), Some("a =one"));
    assert!(wire.inject(&incoming).tracestate.is_none());
}

#[test]
fn full_baggage_allows_sink_enrichment_without_changing_the_wire() {
    let memory = Recorder::default();
    let local = Emitter::builder()
        .sink(TraceIdSink::new(memory.clone()))
        .build()
        .scope();
    let wire = Propagator::new();
    let header = (0..64)
        .map(|i| format!("k{i}=value"))
        .collect::<Vec<_>>()
        .join(",");
    let request = wire.extract(&local, [header.as_str()], Some(PARENT), None);
    {
        let _scope = request.enter();
        monotelemetry::event!("comment.posted");
    }
    let events = memory.take();
    assert_eq!(events[0].context.len(), 65);
    assert_eq!(events[0].context.get("trace_id"), Some(&PARENT[3..35]));
    assert_eq!(request.get("trace_id"), None);
    assert_eq!(
        wire.inject(&request).baggage.unwrap().split(',').count(),
        64
    );
}

#[test]
fn traceparent_round_trips_versions_and_large_vendor_state() {
    let future = format!("01-{}-extension", &PARENT[3..]);
    let parsed = TraceParent::parse(&future).unwrap();
    assert_eq!(parsed.to_string(), future);
    let current = TraceParent::new(parsed.trace_id(), parsed.span_id(), parsed.flags()).unwrap();
    assert_eq!(current.to_string(), PARENT);
    assert_eq!(current.flags_hex(), "01");
    assert!(parsed.is_sampled());
    let state = (0..32)
        .map(|i| format!(",k{i}={}", "x".repeat(20)))
        .collect::<String>();
    let wire = Propagator::new();
    let local = monotelemetry::Scope::default();
    let request = wire.extract(&local, [], Some(PARENT), Some(&state));
    assert_eq!(wire.inject(&request).tracestate, Some(state.clone()));
    let request = wire.extract(&local, [], Some(PARENT), Some(&format!("{state},extra=1")));
    assert!(wire.inject(&request).tracestate.is_none());
}
