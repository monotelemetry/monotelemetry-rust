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
use baggage::MAX_BYTES;
use baggage::MAX_MEMBERS;
use monotelemetry_core::Context;

fn permits(key: &str) -> bool {
    !matches!(
        key,
        "trace_id" | "span_id" | "trace_flags" | "traceId" | "spanId" | "traceFlags"
    ) && !key.eq_ignore_ascii_case("traceparent")
        && !key.eq_ignore_ascii_case("tracestate")
}

pub fn extract<'a>(local: &Context, headers: impl IntoIterator<Item = &'a str>) -> Context {
    let mut bytes = 0;
    let mut members = 0;
    let mut fields = Vec::new();
    for field in headers {
        bytes += field.len() + usize::from(!fields.is_empty());
        if bytes > MAX_BYTES {
            return local.clone();
        }
        members += field.split(',').count();
        if members > MAX_MEMBERS {
            return local.clone();
        }
        fields.push(field);
    }
    let mut incoming = Baggage::from_headers(fields);
    incoming.retain(|key, _| permits(key) && local.get(key).is_none());
    let mut context = Baggage::from(local.clone());
    context.extend_from(&incoming);
    context.into()
}

pub fn inject(context: &Context) -> Option<String> {
    let mut outgoing = Baggage::from(context.clone());
    outgoing.retain(|key, _| permits(key));
    if outgoing.is_empty() {
        return None;
    }
    if let Ok(header) = outgoing.to_header() {
        if outgoing.iter().map(|(key, _)| key).is_sorted()
            && !outgoing.iter().any(|(_, value)| value.contains('='))
        {
            return Some(header);
        }
        let mut members: Vec<_> = header.split(',').collect();
        members.sort_unstable_by_key(|member| member.split_once('=').unwrap().0);
        return pack(members, &[], 0);
    }

    let mut entries: Vec<_> = outgoing.iter().collect();
    entries.sort_unstable_by_key(|(key, _)| *key);
    let members = entries.into_iter().filter_map(|(key, value)| {
        if key.len() + value.len() + 1 > MAX_BYTES {
            return None;
        }
        let properties = outgoing.properties(key).unwrap();
        let mut member = Baggage::new();
        member.insert_with_properties(key.to_owned(), value.to_owned(), properties.iter().cloned());
        member.to_header().ok()
    });
    pack(members, &[], 0)
}

#[cfg(any(feature = "actix", feature = "reqwest", feature = "tower"))]
pub fn additional<'a>(
    existing: impl Iterator<Item = Option<&'a str>>,
    baggage: String,
) -> Option<String> {
    let mut keys = Vec::new();
    let mut bytes = 0;
    for value in existing {
        let value = value?;
        bytes += value.len() + 1;
        if bytes >= MAX_BYTES {
            return None;
        }
        for member in value.split(',') {
            keys.push(member.split('=').next().unwrap().trim());
            if keys.len() >= MAX_MEMBERS {
                return None;
            }
        }
    }
    if keys.is_empty() {
        return Some(baggage);
    }
    pack(baggage.split(','), &keys, bytes)
}

fn pack(
    members: impl IntoIterator<Item = impl AsRef<str>>,
    existing: &[&str],
    reserved: usize,
) -> Option<String> {
    let mut header = String::new();
    let mut remaining = MAX_MEMBERS - existing.len();
    for member in members {
        let member = member.as_ref();
        let (key, rest) = member.split_once('=')?;
        let value = rest.split(';').next().unwrap();
        let extra = 2 * value.matches('=').count();
        let size = member.len() + extra + usize::from(!header.is_empty());
        if existing.contains(&key) || reserved + header.len() + size > MAX_BYTES {
            continue;
        }
        if !header.is_empty() {
            header.push(',');
        }
        if extra == 0 {
            header.push_str(member);
        } else {
            header.push_str(key);
            header.push('=');
            header.push_str(&value.replace('=', "%3D"));
            header.push_str(&rest[value.len()..]);
        }
        remaining -= 1;
        if remaining == 0 {
            break;
        }
    }
    (!header.is_empty()).then_some(header)
}
