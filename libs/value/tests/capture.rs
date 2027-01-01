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

#![cfg(feature = "capture")]

use std::collections::BTreeMap;

use monotelemetry_value::Value;
use monotelemetry_value::to_value;
use serde_json::json;

#[test]
fn map_keys_and_integer_limits_follow_the_event_format() {
    assert_eq!(to_value(&f64::NAN).unwrap(), Value::Null);
    assert!(to_value(&u128::MAX).is_err());
    assert_eq!(to_value(&i64::MIN).unwrap().as_i64(), Some(i64::MIN));
    assert_eq!(to_value(&u64::MAX).unwrap().as_u64(), Some(u64::MAX));
    assert_eq!(
        json!(to_value(&BTreeMap::from([(7, "test")])).unwrap()),
        json!({"7":"test"})
    );
    assert!(to_value(&BTreeMap::from([((1, 2), true)])).is_err());
}

#[test]
fn raw_json_and_nested_enums_round_trip_without_private_keys() {
    #[derive(serde::Serialize)]
    enum Action {
        Start,
        Read(u64),
        Copy(String, String),
        Write { file: String },
    }
    let actions = [
        Action::Start,
        Action::Read(u64::MAX),
        Action::Copy("from".into(), "to".into()),
        Action::Write { file: "F42".into() },
    ];
    let raw = serde_json::value::to_raw_value(&actions).unwrap();
    let direct = to_value(&actions).unwrap();
    assert_eq!(to_value(&raw).unwrap(), direct);
    assert_eq!(json!(direct), json!(actions));
}
