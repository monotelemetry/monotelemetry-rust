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

use monotelemetry_core::Body;
use monotelemetry_core::BodyIntoIter;
use monotelemetry_core::Context;
use monotelemetry_core::ContextIter;

#[test]
fn consuming_both_ends_keeps_the_remaining_body_fields_in_sync() {
    for count in [3, 32] {
        let body: Body = (0..count).map(|i| (i.to_string(), i.into())).collect();
        let mut fields: BodyIntoIter = body.into_iter();
        assert_eq!(fields.next().unwrap().1, 0);
        assert_eq!(fields.next_back().unwrap().1, count - 1);
        assert_eq!(fields.len(), count - 2);
        assert_eq!(fields.as_slice()[0].1, 1);
        let mut saved = fields.clone();
        fields.as_mut_slice()[0].1 = 42.into();
        assert_eq!(fields.next().unwrap().1, 42);
        assert_eq!(saved.next().unwrap().1, 1);
        assert_eq!(fields.count(), count - 3);
    }
}

#[test]
fn borrowed_context_iterators_keep_independent_positions() {
    let ids = Context::new()
        .with("project_id", "P7")
        .with("file_id", "F42");
    let mut fields: ContextIter<'_> = (&ids).into_iter();
    let saved = fields.clone();
    assert_eq!(fields.next(), ids.iter().next());
    assert_eq!(fields.len(), 1);
    assert_eq!(saved.len(), 2);
    assert!(saved.eq(ids.iter()));
}
