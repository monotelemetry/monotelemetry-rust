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

pub use baggage::Baggage;
use baggage::MAX_BYTES;
use baggage::MAX_MEMBERS;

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
        self.inject_with_existing(context, std::iter::empty())
    }

    pub(crate) fn inject_with_existing<'a>(
        &self,
        context: &Baggage,
        existing: impl Iterator<Item = Option<&'a str>>,
    ) -> Headers {
        let baggage = self.encode_baggage_for(context, existing);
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

    fn encode_baggage_for<'a>(
        &self,
        context: &Baggage,
        existing: impl Iterator<Item = Option<&'a str>>,
    ) -> Option<String> {
        if self.keys.is_empty() || context.is_empty() {
            return None;
        }

        let mut existing_keys = Vec::new();
        let mut used_bytes = 0;
        for value in existing {
            let value = value?;
            used_bytes += value.len() + 1;
            if used_bytes >= MAX_BYTES {
                return None;
            }
            for member in value.split(',') {
                existing_keys.push(member.split('=').next().unwrap().trim());
                if existing_keys.len() >= MAX_MEMBERS {
                    return None;
                }
            }
        }
        let max_members = MAX_MEMBERS - existing_keys.len();
        let max_bytes = MAX_BYTES - used_bytes;

        let mut selected = context.clone();
        selected.retain(|key, _| self.keys.contains(&key) && !existing_keys.contains(&key));
        if selected.is_empty() {
            return None;
        }
        if selected.len() <= max_members
            && let Ok(header) = selected.to_header()
            && header.len() <= max_bytes
        {
            return (!header.is_empty()).then_some(header);
        }

        let mut out = String::new();
        let mut count = 0;
        for (key, value) in selected.iter() {
            if count == max_members {
                break;
            }
            let mut single = Baggage::new();
            single.insert_with_properties(
                key.to_owned(),
                value.to_owned(),
                selected.properties(key).unwrap_or_default().iter().cloned(),
            );
            let Ok(encoded) = single.to_header() else {
                continue;
            };
            let sep = usize::from(!out.is_empty());
            if out.len() + sep + encoded.len() > max_bytes {
                continue;
            }
            if sep > 0 {
                out.push(',');
            }
            out.push_str(&encoded);
            count += 1;
        }
        (!out.is_empty()).then_some(out)
    }

    pub fn extract<'a>(
        &self,
        local: &Baggage,
        baggage: impl IntoIterator<Item = &'a str>,
        traceparent: Option<&str>,
    ) -> Baggage {
        let mut context = local.clone();
        if !self.keys.is_empty() {
            let mut incoming = Baggage::from_headers(baggage);
            incoming.retain(|key, _| self.keys.contains(&key) && local.get(key).is_none());
            context.extend_from(&incoming);
        }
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
