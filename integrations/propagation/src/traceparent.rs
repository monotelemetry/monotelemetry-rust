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

use std::fmt;
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TraceParentError;

impl fmt::Display for TraceParentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid W3C traceparent header")
    }
}

impl std::error::Error for TraceParentError {}

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct TraceParent {
    header: Box<str>,
    flags: u8,
}

impl TraceParent {
    pub const HEADER: &'static str = "traceparent";

    pub fn new(trace_id: &str, span_id: &str, flags: u8) -> Option<Self> {
        if !is_valid_hex_id(trace_id.as_bytes(), 32) || !is_valid_hex_id(span_id.as_bytes(), 16) {
            return None;
        }
        Some(Self {
            header: format!("00-{trace_id}-{span_id}-{flags:02x}").into_boxed_str(),
            flags,
        })
    }

    pub fn parse(header: &str) -> Option<Self> {
        let header = trim_http_ows(header);
        if header.len() > 512 || !header.bytes().all(|b| b.is_ascii_graphic() && b != b',') {
            return None;
        }
        let mut parts = header.splitn(5, '-');
        let version = parts.next()?;
        let trace_id = parts.next()?;
        let span_id = parts.next()?;
        let flags_raw = parts.next()?;

        if version.len() != 2 || !is_lower_hex(version.as_bytes()) || version == "ff" {
            return None;
        }
        if let Some(suffix) = parts.next()
            && (version == "00" || suffix.is_empty())
        {
            return None;
        }
        if !is_valid_hex_id(trace_id.as_bytes(), 32) || !is_valid_hex_id(span_id.as_bytes(), 16) {
            return None;
        }
        let fb = flags_raw.as_bytes();
        if fb.len() != 2 || !is_lower_hex(fb) {
            return None;
        }
        let flags = u8::from_str_radix(flags_raw, 16).ok()?;
        Some(Self {
            header: header.into(),
            flags,
        })
    }

    pub fn trace_id(&self) -> &str {
        &self.header[3..35]
    }

    pub fn span_id(&self) -> &str {
        &self.header[36..52]
    }

    pub const fn flags(&self) -> u8 {
        self.flags
    }

    pub fn flags_hex(&self) -> &str {
        &self.header[53..55]
    }

    pub const fn is_sampled(&self) -> bool {
        (self.flags & 0x01) != 0
    }
}

impl fmt::Display for TraceParent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.header)
    }
}

impl fmt::Debug for TraceParent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TraceParent({self})")
    }
}

impl FromStr for TraceParent {
    type Err = TraceParentError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s).ok_or(TraceParentError)
    }
}

fn trim_http_ows(input: &str) -> &str {
    input.trim_matches(|c| matches!(c, ' ' | '\t'))
}

fn is_lower_hex(bytes: &[u8]) -> bool {
    bytes.iter().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_valid_hex_id(bytes: &[u8], expected_len: usize) -> bool {
    bytes.len() == expected_len && is_lower_hex(bytes) && bytes.iter().any(|&b| b != b'0')
}

pub const MAX_STATE_BYTES: usize = 8192;

pub fn valid_state(raw: &str) -> bool {
    if raw.is_empty() || raw.len() > MAX_STATE_BYTES {
        return false;
    }
    let mut keys = Vec::new();
    for member in raw.split(',') {
        let member = trim_http_ows(member);
        if member.is_empty() {
            continue;
        }
        let Some((key, value)) = member.split_once('=') else {
            return false;
        };
        if keys.len() == 32
            || keys.contains(&key)
            || key.len() > 256
            || value.is_empty()
            || value.len() > 256
            || !value.bytes().all(|b| (32..=126).contains(&b) && b != b'=')
        {
            return false;
        }
        let valid = |s: &str| {
            s.bytes()
                .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-' | b'*' | b'/'))
        };
        if let Some((tenant, system)) = key.split_once('@') {
            if tenant.len() > 241
                || system.len() > 14
                || !tenant.starts_with(|c: char| c.is_ascii_alphanumeric())
                || !system.starts_with(|c: char| c.is_ascii_lowercase())
                || !valid(tenant)
                || !valid(system)
            {
                return false;
            }
        } else if !key.starts_with(|c: char| c.is_ascii_lowercase()) || !valid(key) {
            return false;
        }
        keys.push(key);
    }
    !keys.is_empty()
}
