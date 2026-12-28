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
use baggage::HEADER_NAME;
use baggage::Property;
use monotelemetry_core::Context;
use monotelemetry_core::Scope;
use monotelemetry_core::propagation;

fn extract<const N: usize>(local: &Baggage, fields: [&[u8]; N]) -> Baggage {
    let scope = Scope::default().with_context(local.clone().into());
    let scope = propagation::extract(&scope, |name| {
        fields.into_iter().filter(move |_| name == HEADER_NAME)
    });
    Baggage::from(scope.context())
}

fn inject<const N: usize>(local: &Baggage, fields: [&[u8]; N]) -> Option<String> {
    let scope = Scope::default().with_context(local.clone().into());
    let headers = propagation::inject(&scope, |name| {
        fields.into_iter().filter(move |_| name == HEADER_NAME)
    });
    headers
        .iter()
        .find(|(name, _, _)| *name == HEADER_NAME)
        .map(|(_, value, _)| value.to_owned())
}

#[test]
fn context_ignores_empty_keys_and_preserves_empty_values_and_properties() {
    let expected = Context::new().with("region", "");
    let collected: Context = [("", "ignored"), ("region", "")].into_iter().collect();
    let decoded: Context = serde_json::from_str(r#"{"":"ignored","region":""}"#).unwrap();
    assert_eq!(expected.clone().with("", "ignored"), expected);
    assert_eq!(collected, expected);
    assert_eq!(decoded, expected);

    let baggage = Baggage::from_header("region=;local").unwrap();
    let context = Context::from(baggage.clone().with("", "ignored"));
    assert_eq!(context, expected);
    assert_eq!(Baggage::from(context), baggage);
}

#[test]
fn extraction_preserves_local_properties_and_treats_trace_names_as_ordinary_keys() {
    let local = Baggage::from_header("tenant=verified;local").unwrap();
    let incoming = extract(
        &local,
        [
            "tenant=supplied;remote,region=east,traceparent=a,tracestate=b".as_bytes(),
            "region=west;preferred,trace_id=c,span_id=d,trace_flags=e".as_bytes(),
            "traceId=f,spanId=g,traceFlags=h".as_bytes(),
        ],
    );
    assert_eq!(
        incoming.to_header().unwrap(),
        "tenant=verified;local,region=west;preferred,traceparent=a,tracestate=b,trace_id=c,span_id=d,trace_flags=e,traceId=f,spanId=g,traceFlags=h"
    );
    assert_eq!(local.to_header().unwrap(), "tenant=verified;local");
    assert_eq!(
        Baggage::from_header(inject(&incoming, []).unwrap()).unwrap(),
        incoming
    );
}

#[test]
fn extraction_rejects_oversized_carriers_without_accepting_a_prefix() {
    let local = Baggage::new().with("region", "west");
    let remaining = "x=1,".repeat(62) + "k=v";
    let first = "start=ok".as_bytes();
    let full = extract(&local, [first, remaining.as_bytes()]);
    assert_eq!(full.get("k"), Some("v"));
    assert_eq!(
        extract(&local, [first, remaining.as_bytes(), b"x=x"]),
        local
    );
    let tail = format!("x={}", "a".repeat(baggage::MAX_BYTES - first.len() - 3));
    assert_eq!(
        extract(&local, [first, tail.as_bytes()]).get("start"),
        Some("ok")
    );
    assert_eq!(
        extract(&local, [first, format!("{tail}x").as_bytes()]),
        local
    );
    assert_eq!(
        extract(&local, [b"bad=\xff,ok=yes".as_slice()]).get("ok"),
        Some("yes")
    );
}

#[test]
fn injection_preserves_existing_fields_and_encodes_only_missing_keys() {
    let bag = Baggage::from_header("query_id=q=1%2C2;flag;a=b=c,project_id=p1,user_id=U2").unwrap();
    let existing = [
        "app=web=1;v=x=y,user_id=U1".as_bytes(),
        "user_id = U7;first".as_bytes(),
    ];
    let merged = inject(&bag, existing).unwrap();
    assert_eq!(
        merged,
        "app=web=1;v=x=y,user_id=U1,user_id = U7;first,query_id=q%3D1%2C2;flag;a=b%3Dc,project_id=p1"
    );
    assert_eq!(inject(&bag, [merged.as_bytes()]), None);
    let raw = "app=web=1;v=x=y,user_id=U1,user_id = U7;first";
    assert_eq!(inject(&Baggage::new(), existing).as_deref(), Some(raw));
    let conflict = Baggage::new().with("user_id", "other");
    assert_eq!(inject(&conflict, existing).as_deref(), Some(raw));
    assert_eq!(inject(&conflict, [raw.as_bytes()]), None);
    assert_eq!(
        inject(&bag, [b"user_id="]).unwrap(),
        "user_id=,query_id=q%3D1%2C2;flag;a=b%3Dc,project_id=p1"
    );
    for invalid in [b"\xff".as_slice(), b"bad=one\r\n"] {
        assert_eq!(inject(&bag, [invalid]), None);
    }
    assert_eq!(inject(&Baggage::new(), []), None);
}

#[test]
fn injection_skips_invalid_local_keys_without_losing_other_members() {
    let local = Baggage::from_header("file_id=F42;flag")
        .unwrap()
        .with("bad key", "private")
        .with("a,b", "private")
        .with("tenant", "T1");
    assert_eq!(inject(&local, []).unwrap(), "file_id=F42;flag,tenant=T1");
    let merged = inject(&local, [b"tenant=T2;existing"]).unwrap();
    assert_eq!(merged, "tenant=T2;existing,file_id=F42;flag");
    assert_eq!(inject(&local, [merged.as_bytes()]), None);
    assert_eq!(local.get("bad key"), Some("private"));
    assert_eq!(inject(&Baggage::new().with("bad key", "x"), []), None);
}

#[test]
fn injection_leaves_existing_fields_untouched_when_the_merge_exceeds_either_limit() {
    let bag = Baggage::new().with("b", "2").with("a", "=");
    let existing: Baggage = (0..63).map(|i| (format!("k{i}"), "x")).collect();
    let full = existing.to_header().unwrap();
    assert_eq!(inject(&bag, [full.as_bytes()]), None);

    let duplicates = "x=1,".repeat(63) + "x=1";
    assert_eq!(inject(&bag, [duplicates.as_bytes()]), None);
    let existing = format!("k={}", "a".repeat(baggage::MAX_BYTES - 6));
    assert_eq!(inject(&bag, [existing.as_bytes()]), None);
    let fits = Baggage::new().with("b", "2");
    assert_eq!(
        inject(&fits, [existing.as_bytes()]).unwrap(),
        format!("{existing},b=2")
    );
}

#[test]
fn injection_never_sends_partial_baggage_on_encoding_errors() {
    let mut bag = Baggage::new().with("a", "1");
    bag.insert_with_properties("b", "", [Property::flag("bad key")]);
    assert_eq!(inject(&bag, []), None);
    assert_eq!(inject(&bag, [b"existing=ok"]), None);
    bag.insert("b", " ".repeat(2800));
    assert_eq!(inject(&bag, []), None);
}

#[test]
fn oversized_baggage_leaves_trace_propagation_independent() {
    const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let oversized = "a=1,".repeat(baggage::MAX_MEMBERS) + "b=2";
    let local = Scope::default().with("tenant", "local");
    let request = propagation::extract(&local, |name| {
        match name {
            HEADER_NAME => Some(oversized.as_bytes()),
            "traceparent" => Some(PARENT.as_bytes()),
            _ => None,
        }
        .into_iter()
    });
    assert_eq!(request.context(), local.context());
    let headers = propagation::inject(&request, |name| {
        (name == HEADER_NAME)
            .then_some(oversized.as_bytes())
            .into_iter()
    });
    assert_eq!(
        headers.iter().collect::<Vec<_>>(),
        [("traceparent", PARENT, false)]
    );
}
