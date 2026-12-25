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
use monotelemetry::MemorySink;
use monotelemetry_w3c::Baggage;
use monotelemetry_w3c::Headers;
use monotelemetry_w3c::Propagator;
use monotelemetry_w3c::TraceParent;

#[test]
fn only_selected_context_crosses_the_boundary() {
    let prop = Propagator::new(["query_id", "service", "tenant_id"]);
    let client = Emitter::builder().source("service", "api").build();
    let query = client
        .scope()
        .with("query_id", "q=1,2")
        .with("local", "private");
    let headers = prop.inject(query.context());
    let memory = MemorySink::new();
    let worker = Emitter::builder()
        .source("service", "worker")
        .sink(memory.clone())
        .build();
    let local = worker.scope().with("tenant_id", "verified");
    let incoming = prop.extract(
        local.context(),
        [
            headers.baggage.as_deref().unwrap(),
            "tenant_id=remote,other=x",
        ],
        None,
    );
    local
        .with_context(incoming)
        .with("partition_id", "scan-7")
        .run(|| monotelemetry::event!("partition.read"));
    let events = memory.take();
    let event = &events[0];
    assert_eq!(event.source["service"], "worker");
    assert_eq!(event.context.get("query_id"), Some("q=1,2"));
    assert_eq!(event.context.get("tenant_id"), Some("verified"));
    assert_eq!(event.context.get("partition_id"), Some("scan-7"));
    assert_eq!(event.context.len(), 3);
    assert_eq!(local.get("query_id"), None);
    assert_eq!(
        Propagator::default().inject(query.context()),
        Headers::default()
    );
}

#[test]
fn invalid_local_key_does_not_drop_ordered_baggage_or_properties() {
    let prop = Propagator::new(["bad key", "a", "b"]);
    let mut context = Baggage::new().with("bad key", "local");
    context.extend_from(&Baggage::from_header("b=2;origin=edge,a=1;sampled"));
    assert_eq!(
        prop.inject(&context).baggage.as_deref(),
        Some("b=2;origin=edge,a=1;sampled")
    );
}

#[test]
fn baggage_properties_survive_propagation_until_local_replacement() {
    let prop = Propagator::new(["region", "query_id"]);
    let memory = MemorySink::new();
    let local = Emitter::builder().sink(memory.clone()).build().scope();
    let incoming = prop.extract(
        local.context(),
        ["query_id=q%3D1%2C2;origin=edge;sampled,region=eu"],
        None,
    );
    let scope = local.with_context(incoming);
    assert_eq!(
        prop.inject(scope.context()).baggage.as_deref(),
        Some("query_id=q=1%2C2;origin=edge;sampled,region=eu")
    );
    scope.run(|| monotelemetry::event!("query.received"));
    let event = memory.take().pop().unwrap();
    assert_eq!(
        event.context.iter().collect::<Vec<_>>(),
        [("query_id", "q=1,2"), ("region", "eu")]
    );
    let replaced = scope.with("query_id", "local");
    assert_eq!(
        prop.inject(replaced.context()).baggage.as_deref(),
        Some("query_id=local,region=eu")
    );
}

#[test]
fn traceparent_is_opt_in_and_remote_span_is_not_local() {
    let header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let memory = MemorySink::new();
    let local = Emitter::builder().sink(memory.clone()).build().scope();
    let prop = Propagator::new(["trace_id", "span_id", "trace_flags"]);
    let baggage = ["trace_id=ignored,span_id=ignored,trace_flags=ff"];
    assert_eq!(
        prop.extract(local.context(), baggage, Some(header))
            .get("trace_id"),
        None
    );
    let prop = prop.with_trace_context();
    let ctx = prop.extract(local.context(), baggage, Some(header));
    assert_eq!(
        ctx.get("trace_id"),
        Some("4bf92f3577b34da6a3ce929d0e0e4736")
    );
    assert_eq!(ctx.get("trace_flags"), Some("01"));
    assert_eq!(ctx.get("span_id"), None);
    local
        .with_context(ctx.clone())
        .run(|| monotelemetry::event!("request.received"));
    let event = memory.take().pop().unwrap();
    assert_eq!(event.context.len(), 2);
    assert_eq!(prop.inject(&ctx), Headers::default());
    let outgoing = prop.inject(&ctx.with("span_id", "1111111111111111"));
    assert_eq!(outgoing.baggage, None);
    let next: TraceParent = outgoing.traceparent.unwrap().parse().unwrap();
    assert_eq!(next.trace_id(), "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(next.span_id(), "1111111111111111");
    assert!(next.is_sampled());
    assert_eq!(
        next.to_string(),
        "00-4bf92f3577b34da6a3ce929d0e0e4736-1111111111111111-01"
    );
    for invalid in [
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
    ] {
        assert_eq!(
            prop.extract(local.context(), baggage, Some(invalid))
                .get("trace_id"),
            None
        );
    }
}
