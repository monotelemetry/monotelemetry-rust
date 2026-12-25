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

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

pub use monotelemetry_baggage::Baggage;

#[cfg(feature = "actix")]
mod actix;
#[cfg(feature = "actix")]
pub use self::actix::Actix;

#[cfg(feature = "tower")]
mod tower;
#[cfg(feature = "tower")]
pub use self::tower::PropagationLayer;
#[cfg(feature = "tower")]
pub use self::tower::PropagationService;
#[cfg(feature = "tower")]
pub use self::tower::ResponseFuture;
#[cfg(feature = "tower")]
pub use self::tower::ScopedBody;

mod traceparent;
pub use self::traceparent::TraceParent;
pub use self::traceparent::TraceParentError;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Headers {
    pub baggage: Option<String>,
    pub traceparent: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct Propagator {
    keys: Vec<&'static str>,
    trace_context: bool,
}

impl Propagator {
    pub fn new(keys: impl IntoIterator<Item = &'static str>) -> Self {
        let mut permitted = Vec::new();
        for key in keys {
            if !matches!(key, "trace_id" | "span_id" | "trace_flags") {
                permitted.push(key);
            }
        }
        Self {
            keys: permitted,
            trace_context: false,
        }
    }

    pub fn with_trace_context(mut self) -> Self {
        self.trace_context = true;
        self
    }

    pub fn inject(&self, context: &Baggage) -> Headers {
        let selected = self
            .keys
            .iter()
            .filter_map(|&key| context.get(key).map(|value| (key, value)));
        let baggage = Baggage::new().with_many(selected).encode_baggage();
        let mut traceparent = None;
        if self.trace_context
            && let Some(trace_id) = context.get("trace_id")
            && let Some(span_id) = context.get("span_id")
        {
            let flags = context.get("trace_flags").unwrap_or("00");
            if flags.len() == 2
                && flags.as_bytes().iter().all(u8::is_ascii_hexdigit)
                && let Ok(flags) = u8::from_str_radix(flags, 16)
                && let Some(parent) = TraceParent::new(trace_id, span_id, flags)
            {
                traceparent = Some(parent.to_string());
            }
        }
        Headers {
            baggage,
            traceparent,
        }
    }

    pub fn extract<'a>(
        &self,
        local: &Baggage,
        baggage: impl IntoIterator<Item = &'a str>,
        traceparent: Option<&str>,
    ) -> Baggage {
        let mut context = if self.keys.is_empty() {
            local.clone()
        } else {
            let incoming = Baggage::decode_baggage(baggage);
            let selected = self.keys.iter().filter_map(|&key| {
                if local.get(key).is_some() {
                    return None;
                }
                incoming.get(key).map(|value| (key, value))
            });
            local.with_many(selected)
        };
        if self.trace_context
            && context.get("trace_id").is_none()
            && let Some(parent) = traceparent.and_then(TraceParent::parse)
        {
            context = context.with_many([
                ("trace_id", parent.trace_id()),
                ("trace_flags", parent.flags_hex()),
            ]);
        }
        context
    }
}

#[cfg(any(feature = "actix", feature = "tower"))]
fn additional_baggage<'a>(
    existing: impl Iterator<Item = Option<&'a str>>,
    baggage: String,
) -> Option<String> {
    let mut keys = Vec::new();
    let mut bytes = 0;
    for value in existing {
        let value = value?;
        bytes += value.len() + 1;
        if bytes >= Baggage::MAX_BYTES {
            return None;
        }
        for member in value.split(',') {
            keys.push(member.split('=').next().unwrap().trim());
            if keys.len() >= Baggage::MAX_ENTRIES {
                return None;
            }
        }
    }
    if keys.is_empty() {
        return Some(baggage);
    }

    let mut extra = String::new();
    let mut remaining = Baggage::MAX_ENTRIES - keys.len();
    for member in baggage.split(',') {
        let key = member.split_once('=').unwrap().0;
        if keys.contains(&key) || bytes + member.len() > Baggage::MAX_BYTES {
            continue;
        }
        if !extra.is_empty() {
            extra.push(',');
        }
        extra.push_str(member);
        bytes += member.len() + 1;
        remaining -= 1;
        if remaining == 0 {
            break;
        }
    }
    (!extra.is_empty()).then_some(extra)
}
