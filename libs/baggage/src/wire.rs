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

use std::borrow::Cow;

use crate::baggage::Baggage;

pub(crate) const BAGGAGE_HEADER: &str = "baggage";

pub(crate) const MAX_BAGGAGE_ENTRIES: usize = 64;
pub(crate) const MAX_BAGGAGE_BYTES: usize = 8192;

pub(crate) fn encode(baggage: &Baggage) -> Option<String> {
    if baggage.is_empty() {
        return None;
    }
    let mut pairs: Vec<(&str, &str)> = Vec::with_capacity(baggage.len());
    for (key, value) in baggage.iter() {
        if is_valid_key(key.as_bytes()) {
            pairs.push((key, value));
        }
    }
    pairs.sort_unstable_by(|a, b| a.0.cmp(b.0));

    let mut out_len = 0usize;
    let mut emitted = 0usize;
    pairs.retain(|&(key, value)| {
        if emitted >= MAX_BAGGAGE_ENTRIES {
            return false;
        }
        let remaining = MAX_BAGGAGE_BYTES - out_len;
        let prefix_len = usize::from(out_len > 0) + key.len() + 1;
        if prefix_len.saturating_add(value.len()) > remaining {
            return false;
        }
        let entry_len = prefix_len.saturating_add(percent_encoded_len(value));
        if entry_len > remaining {
            return false;
        }
        out_len += entry_len;
        emitted += 1;
        true
    });

    if out_len == 0 {
        return None;
    }

    let mut out = String::with_capacity(out_len);
    for (idx, (key, value)) in pairs.into_iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(key);
        out.push('=');
        percent_encode(value, &mut out);
    }
    debug_assert_eq!(out.len(), out_len);
    Some(out)
}

pub(crate) fn decode<'a>(headers: impl IntoIterator<Item = &'a str>) -> Baggage {
    let mut pairs: Vec<(&'a str, Cow<'a, str>)> = Vec::new();
    let mut consumed_bytes = 0usize;

    'headers: for (header_idx, header) in headers.into_iter().enumerate() {
        if header_idx > 0 {
            if consumed_bytes >= MAX_BAGGAGE_BYTES {
                break;
            }
            consumed_bytes += 1;
        }
        if consumed_bytes >= MAX_BAGGAGE_BYTES {
            break;
        }
        let mut pos = 0usize;
        loop {
            let sep = usize::from(pos > 0);
            let remaining = MAX_BAGGAGE_BYTES - consumed_bytes;
            let Some(max_member_len) = remaining.checked_sub(sep) else {
                break 'headers;
            };
            let rest = &header[pos..];
            if rest.len() <= max_member_len {
                if let Some(comma) = rest.as_bytes().iter().position(|&b| b == b',') {
                    parse_member(&rest[..comma], &mut pairs);
                    consumed_bytes += sep + comma;
                    pos += comma + 1;
                } else {
                    parse_member(rest, &mut pairs);
                    consumed_bytes += sep + rest.len();
                    break;
                }
            } else if let Some(comma) = rest.as_bytes()[..=max_member_len]
                .iter()
                .position(|&b| b == b',')
            {
                parse_member(&rest[..comma], &mut pairs);
                consumed_bytes += sep + comma;
                pos += comma + 1;
            } else {
                break 'headers;
            }
        }
    }

    Baggage::from_unique_pairs(pairs)
}

fn trim_http_ows(input: &str) -> &str {
    input.trim_matches(|c| matches!(c, ' ' | '\t'))
}

fn parse_member<'a>(member: &'a str, pairs: &mut Vec<(&'a str, Cow<'a, str>)>) {
    let entry = trim_http_ows(member.split(';').next().unwrap_or_default());
    let Some((raw_key, raw_value)) = entry.split_once('=') else {
        return;
    };
    let key = trim_http_ows(raw_key);
    if !is_valid_key(key.as_bytes()) {
        return;
    }
    if let Some(existing) = pairs.iter_mut().find(|(k, _)| *k == key) {
        existing.1 = percent_decode(trim_http_ows(raw_value));
    } else if pairs.len() < MAX_BAGGAGE_ENTRIES {
        pairs.push((key, percent_decode(trim_http_ows(raw_value))));
    }
}

const fn is_valid_key_byte(byte: u8) -> bool {
    byte.is_ascii_graphic()
        && !matches!(
            byte,
            b'(' | b')'
                | b','
                | b'/'
                | b':'
                | b';'
                | b'<'
                | b'='
                | b'>'
                | b'?'
                | b'@'
                | b'['
                | b'\\'
                | b']'
                | b'{'
                | b'}'
                | b'"'
        )
}

fn is_valid_key(key: &[u8]) -> bool {
    !key.is_empty() && key.iter().copied().all(is_valid_key_byte)
}

const fn is_unescaped_value_byte(byte: u8) -> bool {
    byte.is_ascii_graphic() && !matches!(byte, b'"' | b',' | b';' | b'\\' | b'%')
}

fn percent_encoded_len(input: &str) -> usize {
    input
        .bytes()
        .map(|byte| if is_unescaped_value_byte(byte) { 1 } else { 3 })
        .sum()
}

fn percent_encode(input: &str, out: &mut String) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let bytes = input.as_bytes();
    let mut chunk_start = 0;
    for (idx, &byte) in bytes.iter().enumerate() {
        if !is_unescaped_value_byte(byte) {
            if chunk_start < idx {
                out.push_str(&input[chunk_start..idx]);
            }
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
            chunk_start = idx + 1;
        }
    }
    if chunk_start < bytes.len() {
        out.push_str(&input[chunk_start..]);
    }
}

fn percent_decode(input: &str) -> Cow<'_, str> {
    let bytes = input.as_bytes();
    let mut scan = 0;
    let first_escape = loop {
        let Some(rel) = bytes[scan..].iter().position(|&b| b == b'%') else {
            return Cow::Borrowed(input);
        };
        let pos = scan + rel;
        if pos + 2 < bytes.len()
            && hex_val(bytes[pos + 1]).is_some()
            && hex_val(bytes[pos + 2]).is_some()
        {
            break pos;
        }
        scan = pos + 1;
    };
    let mut out = Vec::with_capacity(bytes.len());
    out.extend_from_slice(&bytes[..first_escape]);
    let mut idx = first_escape;
    while idx < bytes.len() {
        if bytes[idx] == b'%'
            && idx + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[idx + 1]), hex_val(bytes[idx + 2]))
        {
            out.push((hi << 4) | lo);
            idx += 3;
            continue;
        }
        out.push(bytes[idx]);
        idx += 1;
    }
    match String::from_utf8(out) {
        Ok(s) => Cow::Owned(s),
        Err(err) => Cow::Owned(String::from_utf8_lossy(err.as_bytes()).into_owned()),
    }
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
