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

use monotelemetry_baggage::Baggage;

#[test]
fn updates_and_removals_leave_the_original_baggage_intact() {
    let request = Baggage::new().with("tenant", "acme").with("attempt", 1);
    let retry = request.with_many([("attempt", "2"), ("attempt", "3"), ("", "ignored")]);
    let worker = retry.merge_from(&Baggage::new().with("region", "eu").with("attempt", 4));

    assert_eq!(request.get("attempt"), Some("1"));
    assert_eq!(retry.get("attempt"), Some("3"));
    assert_eq!(
        worker.iter().collect::<Vec<_>>(),
        [("tenant", "acme"), ("attempt", "4"), ("region", "eu")]
    );
    let stripped = worker.without("region").without("unknown");
    assert_eq!(
        stripped,
        Baggage::new().with("attempt", 4).with("tenant", "acme")
    );
    assert_eq!(worker.get("region"), Some("eu"));
    assert!(stripped.without("tenant").without("attempt").is_empty());
}

#[test]
fn full_baggage_still_accepts_updates_to_existing_keys() {
    let full = Baggage::new().with_many((0..Baggage::MAX_ENTRIES).map(|n| (format!("k{n}"), n)));
    let overlay = Baggage::new()
        .with("extra", "ignored")
        .with("k0", "updated");
    let expected = full.with("k0", "updated");
    assert_eq!(expected.get("k0"), Some("updated"));
    assert_eq!(expected.len(), Baggage::MAX_ENTRIES);
    assert_eq!(expected.with("extra", "ignored"), expected);
    assert_eq!(full.with_many(overlay.iter()), expected);
    assert_eq!(full.merge_from(&overlay), expected);

    let encoded = full.encode_baggage().unwrap();
    assert_eq!(
        Baggage::decode_baggage([&encoded, "extra=ignored,k0=updated"]),
        expected
    );
}

#[test]
fn successive_updates_preserve_key_order_across_branches_and_merges() {
    let base = Baggage::new().with_many([
        ("tenant", "acme"),
        ("region", "us"),
        ("request", "a-long-request-id-used-across-branches"),
        ("query", "q1"),
    ]);
    let local = base.with("region", "eu").with("task", 1);
    let retry = local.with_many([("task", "2"), ("attempt", "1"), ("region", "ap")]);
    let other = base.with("region", "uk").with("step", "read");
    let merged = retry.merge_from(&other);
    assert_ne!(local, other);
    assert_eq!(base.get("region"), Some("us"));
    assert_eq!(local.get("task"), Some("1"));
    assert_eq!(retry.get("region"), Some("ap"));
    assert_eq!(merged.iter().len(), 7);
    assert_eq!(
        merged.iter().collect::<Vec<_>>(),
        [
            ("tenant", "acme"),
            ("region", "uk"),
            ("request", "a-long-request-id-used-across-branches"),
            ("query", "q1"),
            ("task", "2"),
            ("attempt", "1"),
            ("step", "read"),
        ]
    );
    assert_eq!(local.without("task"), base.with("region", "eu"));
    assert_eq!(merged.without("attempt").without("task"), other);
    assert_eq!(local.merge_from(&base), base.with("task", 1));
    let encoded = local.encode_baggage().unwrap();
    assert_eq!(Baggage::decode_baggage([encoded.as_str()]), local);
    #[cfg(feature = "serde")]
    assert_eq!(
        serde_json::from_value::<Baggage>(serde_json::to_value(&local).unwrap()).unwrap(),
        local
    );
}

#[test]
fn header_round_trip_escapes_values_and_ignores_invalid_members() {
    assert_eq!(Baggage::new().encode_baggage(), None);
    let baggage = Baggage::new()
        .with("tenant_id", "acme")
        .with("note", "a,b;c %20 中文")
        .with("_internal", "keep")
        .with("bad key", "ignored");
    let header = baggage.encode_baggage().unwrap();
    assert!(header.starts_with("_internal=keep,note=a%2Cb%3Bc"));
    assert!(!header.contains("bad key"));
    let decoded = Baggage::decode_baggage([
        header.as_str(),
        "tenant_id=override;ttl=60, broken, extra=val%3D1, bad_pct=100%ZZ%2, bad_utf8=a%FFb",
    ]);
    assert_eq!(decoded.get("tenant_id"), Some("override"));
    assert_eq!(decoded.get("note"), Some("a,b;c %20 中文"));
    assert_eq!(decoded.get("_internal"), Some("keep"));
    assert_eq!(decoded.get("extra"), Some("val=1"));
    assert_eq!(decoded.get("bad_pct"), Some("100%ZZ%2"));
    assert_eq!(decoded.get("bad_utf8"), Some("a\u{fffd}b"));
    assert_eq!(decoded.len(), 6);
}

#[test]
fn header_limits_count_escaped_bytes_and_separators() {
    let exact = Baggage::new().with("a", "x".repeat(Baggage::MAX_BYTES - 2));
    assert_eq!(exact.encode_baggage().unwrap().len(), Baggage::MAX_BYTES);
    let oversize = Baggage::new()
        .with("a", "x".repeat(Baggage::MAX_BYTES - 1))
        .with("b", " ".repeat(Baggage::MAX_BYTES / 2))
        .with("c", "ok");
    assert_eq!(oversize.encode_baggage().as_deref(), Some("c=ok"));

    let first = format!("a={}", "x".repeat(Baggage::MAX_BYTES - 5));
    let exact_fit = Baggage::decode_baggage([first.as_str(), "b="]);
    assert_eq!(exact_fit.get("b"), Some(""));
    let overflow = Baggage::decode_baggage([first.as_str(), "b=1"]);
    assert_eq!(overflow.get("a"), exact_fit.get("a"));
    assert_eq!(overflow.get("b"), None);

    let wide = format!("a=1,wide={},c=3", "中".repeat(3000));
    assert_eq!(
        Baggage::decode_baggage([wide.as_str()]),
        Baggage::new().with("a", 1)
    );
}

#[cfg(feature = "serde")]
#[test]
fn json_round_trip_uses_string_values_and_the_last_duplicate() {
    let baggage: Baggage =
        serde_json::from_str(r#"{"tenant":"acme","attempt":"1","":"skip","attempt":"2"}"#).unwrap();
    let json = serde_json::to_value(&baggage).unwrap();
    assert_eq!(json, serde_json::json!({"tenant":"acme", "attempt":"2"}));
    assert_eq!(serde_json::from_value::<Baggage>(json).unwrap(), baggage);
    assert!(serde_json::from_str::<Baggage>(r#"{"attempt":1}"#).is_err());
    assert!(serde_json::from_str::<Baggage>("[]").is_err());

    let fields: Vec<_> = (0..=Baggage::MAX_ENTRIES)
        .map(|n| format!(r#""k{n}":"{n}""#))
        .collect();
    let capped: Baggage =
        serde_json::from_str(&format!(r#"{{{},"k0":"again"}}"#, fields.join(","))).unwrap();
    assert_eq!(capped.len(), Baggage::MAX_ENTRIES);
    assert_eq!(capped.get("k0"), Some("again"));
}
