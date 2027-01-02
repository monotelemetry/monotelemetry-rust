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
use monotelemetry_core::Context;
use monotelemetry_core::Scope;

fn read(header: &str) -> Context {
    let bag = Baggage::from_header(header).unwrap();
    Context::from_scope(&Scope::new().with(bag))
}

fn write(context: Context) -> String {
    let request = Scope::new().with(context);
    Baggage::from_scope(&request).unwrap().to_header().unwrap()
}

#[test]
fn reading_context_defaults_to_empty_without_binding_baggage() {
    let _root = Scope::new().enter();
    assert!(Context::current().is_empty());
    assert!(Context::from_scope(&Scope::current()).is_empty());
    assert_eq!(Baggage::current(), None);

    let _bound = Scope::bind(Context::default());
    assert!(Context::current().is_empty());
    assert!(Context::from_scope(&Scope::current()).is_empty());
    assert_eq!(Baggage::current(), Some(Baggage::new()));
}

#[test]
fn context_ignores_empty_keys_and_preserves_empty_values_and_properties() {
    let expected = Context::default().with("region", "");
    assert_eq!(expected.clone().with("", "ignored"), expected);

    let baggage = "region=;local";
    let context = read(baggage).with("", "ignored");
    assert_eq!(context, expected);
    assert_eq!(serde_json::to_string(&context).unwrap(), r#"{"region":""}"#);
    assert_eq!(write(context), baggage);
}

#[test]
fn editing_context_only_clears_properties_of_the_affected_members() {
    let input = "region=;local,user_id=U7;private,project_id=P7;origin=edge;flag";
    let original = read(input);
    let mut edited = original.clone();
    assert_eq!(edited.insert("", "ignored"), None);
    assert_eq!(edited.insert("region", "us").as_deref(), Some(""));
    assert_eq!(edited.remove("user_id").as_deref(), Some("U7"));
    assert_eq!(edited.remove("user_id"), None);
    assert_eq!(edited.insert("file_id", ""), None);
    assert_eq!(edited.get("file_id"), Some(""));
    assert!(!edited.contains_key(""));
    assert_eq!(
        write(edited),
        "region=us,project_id=P7;origin=edge;flag,file_id="
    );
    assert_eq!(write(original), input);
}

#[test]
fn collecting_context_matches_repeated_insertion() {
    let fields = [
        ("region", "eu"),
        ("", "ignored"),
        ("region", ""),
        ("id", "7"),
    ];
    let mut expected = Context::default();
    for (key, value) in fields {
        expected.insert(key, value);
    }
    let collected: Context = fields
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
    assert_eq!(collected, expected);
}
