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

use monotelemetry_core::event::Body;

#[test]
fn consuming_both_ends_keeps_the_remaining_body_fields_in_sync() {
    for count in [3, 32] {
        let body: Body = (0..count).map(|i| (i.to_string(), i.into())).collect();
        let mut fields = body.into_iter();
        assert_eq!(fields.next().unwrap().1, 0);
        assert_eq!(fields.next_back().unwrap().1, count - 1);
        assert_eq!(fields.len(), count - 2);
        let mut saved = fields.clone();
        assert_eq!(fields.next().unwrap().1, 1);
        assert_eq!(saved.next().unwrap().1, 1);
        assert_eq!(fields.count(), count - 3);
    }
}
