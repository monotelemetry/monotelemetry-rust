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

use monotelemetry_core::event::Array;
use monotelemetry_core::event::Number;
use monotelemetry_core::event::Object;
use monotelemetry_core::event::Text;
use monotelemetry_core::event::Value;
use serde_json::json;

#[test]
fn static_text_keeps_the_original_storage_across_clones() {
    let path = "services/indexer/src/handlers/upload.rs:128";
    let value = Value::String(Text::from_static(path));
    let copy = value.clone();
    assert_eq!(value.as_str().unwrap().as_ptr(), path.as_ptr());
    assert_eq!(copy.as_str().unwrap().as_ptr(), path.as_ptr());
    assert_eq!(json!(copy), path);
}

#[test]
fn numbers_preserve_integer_precision_and_reject_non_finite_floats() {
    assert_eq!(Value::from(1_i64), Value::from(1_u64));
    assert_ne!(Value::from(1.0), Value::from(1_i64));
    for f in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_eq!(Number::from_f64(f), None);
        assert_eq!(Value::from(f), Value::Null);
    }
    for n in [i64::MIN, -1, 0, 1, (1 << 53) + 1, i64::MAX] {
        let v = Value::from(n);
        assert_eq!(v.as_i64(), Some(n));
        assert_eq!(v.as_u64(), u64::try_from(n).ok());
        assert_eq!(serde_json::to_string(&v).unwrap(), n.to_string());
    }
    for n in [i64::MAX as u64 + 1, u64::MAX] {
        let v = Value::from(n);
        assert_eq!(v.as_i64(), None);
        assert_eq!(v.as_u64(), Some(n));
        assert_eq!(serde_json::to_string(&v).unwrap(), n.to_string());
    }
}

#[test]
fn nested_values_keep_the_last_duplicate_and_edit_independently() {
    let mut row: Value = [
        ("id", 1.into()),
        ("labels", false.into()),
        ("labels", vec!["a".into(), "b".into()].into()),
    ]
    .into_iter()
    .collect();
    let original = row.clone();
    let Value::Object(fields) = &mut row else {
        panic!()
    };
    let Value::Array(labels) = fields.get_mut("labels").unwrap() else {
        panic!()
    };
    labels[0] = "edited".into();
    labels.reverse();
    fields.remove("id");
    assert_eq!(json!(row), json!({"labels": ["b", "edited"]}));
    assert_eq!(json!(original), json!({"labels": ["a", "b"], "id": 1}));
    assert_eq!(row["missing"], Value::Null);
    assert_eq!(row["labels"][2], Value::Null);
}

#[test]
fn array_edits_preserve_order_and_distinguish_null_from_missing() {
    let mut items = Array::default();
    items.push(Value::Null);
    items.insert(0, 1.into());
    items.insert(1, 2.into());
    items.insert(items.len(), 3.into());
    assert_eq!(items.remove(99), None);
    assert_eq!(items.remove(2), Some(Value::Null));
    let mut seen = Vec::new();
    items.retain(|x| {
        seen.push(x.as_u64().unwrap());
        x.as_u64() != Some(2)
    });
    assert_eq!(seen, [1, 2, 3]);
    assert_eq!(json!(items), json!([1, 3]));
    items.retain(|_| false);
    assert_eq!(json!(items), json!([]));
    items.retain(|_| panic!());
    items.push("end".into());
    assert_eq!(json!(items), json!(["end"]));
}

#[test]
fn retaining_fields_preserves_lookup_and_value_edits() {
    let mut fields: Object = [("z", 1.into()), ("a", 2.into()), ("m", Value::Null)]
        .into_iter()
        .collect();
    fields.retain(|k, v| {
        if k == "a" {
            *v = Value::Bool(true);
        }
        k != "m"
    });
    assert!(!fields.contains_key("m"));
    assert_eq!(fields.remove("a"), Some(Value::Bool(true)));
    assert_eq!(fields.insert("m", Value::Null), None);
    assert_eq!(fields.get("z"), Some(&Value::from(1)));
    fields.retain(|_, _| false);
    assert!(fields.is_empty());
}

#[test]
fn consuming_nested_values_preserves_owned_and_static_keys() {
    let key = String::from("attachments");
    let address = key.as_ptr();
    let object: Object = [(key, Value::from(vec!["report".into()]))]
        .into_iter()
        .collect();
    let (key, value) = object.into_iter().next().unwrap();
    assert_eq!(key.as_ptr(), address);
    let Value::Array(entries) = value else {
        panic!()
    };
    let fields: Object = [("file", entries.into_iter().next().unwrap())]
        .into_iter()
        .collect();
    let (key, value) = fields.into_iter().next().unwrap();
    assert!(matches!(key, std::borrow::Cow::Borrowed("file")));
    assert_eq!(value, "report");
}
