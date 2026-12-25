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

use http::HeaderMap;
#[cfg(any(feature = "tower", feature = "reqwest"))]
use http::HeaderValue;
use monotelemetry_core::Scope;

use crate::Propagator;
use crate::TraceParent;
#[cfg(any(feature = "tower", feature = "reqwest"))]
use crate::baggage_headers;
#[cfg(any(feature = "tower", feature = "poem"))]
use crate::trace_headers;

impl Propagator {
    #[cfg(any(feature = "tower", feature = "poem"))]
    pub(crate) fn extract_headers(&self, local: &Scope, headers: &HeaderMap) -> Scope {
        let (parent, state) = trace_headers(
            headers
                .get_all(TraceParent::HEADER)
                .iter()
                .map(|v| v.to_str().ok()),
            headers
                .get_all("tracestate")
                .iter()
                .map(|v| v.to_str().ok()),
        );
        self.extract(
            local,
            headers
                .get_all(baggage::HEADER_NAME)
                .iter()
                .filter_map(|v| v.to_str().ok()),
            parent,
            state.as_deref(),
        )
    }

    #[cfg(any(feature = "tower", feature = "reqwest"))]
    pub(crate) fn inject_headers(&self, headers: &mut HeaderMap, scope: &Scope) {
        let outgoing = self.inject(scope);
        if let Some(baggage) = outgoing.baggage {
            append_baggage(headers, baggage);
        }
        if let Some(parent) = outgoing.traceparent
            && !headers.contains_key(TraceParent::HEADER)
            && !headers.contains_key("tracestate")
        {
            headers.insert(TraceParent::HEADER, HeaderValue::try_from(parent).unwrap());
            if let Some(state) = outgoing.tracestate {
                let mut value = HeaderValue::try_from(state).unwrap();
                value.set_sensitive(true);
                headers.insert("tracestate", value);
            }
        }
    }
}

#[cfg(any(feature = "tower", feature = "reqwest"))]
fn append_baggage(headers: &mut HeaderMap, baggage: String) {
    let existing = headers
        .get_all(baggage::HEADER_NAME)
        .iter()
        .map(|v| v.to_str().ok());
    let Some(baggage) = baggage_headers::additional(existing, baggage) else {
        return;
    };
    let mut header = HeaderValue::try_from(baggage).unwrap();
    header.set_sensitive(true);
    headers.append(baggage::HEADER_NAME, header);
}

#[cfg(all(test, any(feature = "tower", feature = "reqwest")))]
mod tests {
    use super::*;

    #[test]
    fn existing_baggage_retains_values_and_properties() {
        let mut headers = HeaderMap::new();
        headers.append("baggage", HeaderValue::from_static("app=web;v=1"));
        headers.append("baggage", HeaderValue::from_static("user_id = U7"));
        append_baggage(&mut headers, "post_id=P42,user_id=U2".into());
        append_baggage(&mut headers, "post_id=P42".into());
        let values: Vec<_> = headers.get_all("baggage").iter().collect();
        assert_eq!(values, ["app=web;v=1", "user_id = U7", "post_id=P42"]);
        assert!(values[2].is_sensitive());
    }

    #[test]
    fn baggage_limits_apply_across_header_lines() {
        let mut headers = HeaderMap::new();
        let existing = (1..baggage::MAX_MEMBERS)
            .map(|i| format!("k{i}=v"))
            .collect::<Vec<_>>()
            .join(",");
        headers.append("baggage", existing.try_into().unwrap());
        append_baggage(&mut headers, "a=1,b=2".into());
        assert_eq!(
            headers.get_all("baggage").iter().next_back().unwrap(),
            "a=1"
        );
        append_baggage(&mut headers, "c=3".into());
        assert_eq!(headers.len(), 2);

        let existing = format!("k={}", "a".repeat(baggage::MAX_BYTES - 6));
        headers.insert("baggage", existing.try_into().unwrap());
        append_baggage(&mut headers, "a=12,b=2".into());
        assert_eq!(
            headers.get_all("baggage").iter().next_back().unwrap(),
            "b=2"
        );
        append_baggage(&mut headers, "c=3".into());
        assert_eq!(headers.len(), 2);
    }
}
