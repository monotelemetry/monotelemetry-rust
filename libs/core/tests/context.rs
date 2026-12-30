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

#[test]
fn context_ignores_empty_keys_and_preserves_empty_values_and_properties() {
    let expected = Context::new().with("region", "");
    let collected: Context = [("", "ignored"), ("region", "")].into_iter().collect();
    assert_eq!(expected.clone().with("", "ignored"), expected);
    assert_eq!(collected, expected);

    let baggage = Baggage::from_header("region=;local").unwrap();
    let context = Context::from(baggage.clone().with("", "ignored"));
    assert_eq!(context, expected);
    assert_eq!(serde_json::to_string(&context).unwrap(), r#"{"region":""}"#);
    assert_eq!(Baggage::from(context), baggage);
}
