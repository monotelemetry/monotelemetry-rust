use daymark::Attributes;
use daymark::Timestamp;
use prost::encoding::encode_varint;
use prost::encoding::encoded_len_varint;

use crate::frame::FrameReader;
use crate::frame::Item;
use crate::proto;
use crate::proto::KeyValue;

pub(crate) const SCOPE_NAME: &str = "daymark";
pub(crate) const SCOPE_VERSION: &str = env!("CARGO_PKG_VERSION");

const TRACE_ID_KEY: &str = "trace_id";
const SPAN_ID_KEY: &str = "span_id";
const TRACE_FLAGS_KEY: &str = "trace_flags";
pub(crate) const CODE_FILE_KEY: &str = "code.file.path";
pub(crate) const CODE_LINE_KEY: &str = "code.line.number";
pub(crate) const MAX_OTLP_VALUE_DEPTH: u8 = 24;

struct WireWriter<'a> {
    buf: &'a mut Vec<u8>,
    end: usize,
}

impl WireWriter<'_> {
    fn bytes(&mut self, value: &[u8]) -> Option<()> {
        if value.len() > self.end - self.buf.len() {
            return None;
        }
        self.buf.extend_from_slice(value);
        Some(())
    }

    fn varint(&mut self, value: u64) -> Option<()> {
        if encoded_len_varint(value) > self.end - self.buf.len() {
            return None;
        }
        encode_varint(value, self.buf);
        Some(())
    }

    fn bytes_field(&mut self, tag: u8, value: &[u8]) -> Option<()> {
        self.bytes(&[(tag << 3) | 2])?;
        self.varint(value.len() as u64)?;
        self.bytes(value)
    }

    fn begin(&mut self, tag: u8) -> Option<usize> {
        self.bytes(&[(tag << 3) | 2, 0])?;
        Some(self.buf.len())
    }

    fn finish(&mut self, start: usize) -> Option<()> {
        let end = self.buf.len();
        let len = end - start;
        if len < 128 {
            self.buf[start - 1] = len as u8;
            return Some(());
        }
        let extra = encoded_len_varint(len as u64) - 1;
        if extra > self.end - end {
            return None;
        }
        self.buf.resize(end + extra, 0);
        self.buf.copy_within(start..end, start + extra);
        encode_varint(len as u64, &mut &mut self.buf[start - 1..start + extra]);
        Some(())
    }

    fn uint(&mut self, value: u64) -> Option<()> {
        if i64::try_from(value).is_ok() {
            self.bytes(&[3 << 3])?;
            return self.varint(value);
        }
        self.bytes_field(1, value.to_string().as_bytes())
    }

    fn string_attr(&mut self, tag: u8, key: &str, value: &str) -> Option<()> {
        let inner = proto::ld_field_len(1, value.len());
        let len = proto::key_len_bytes(key) + proto::ld_field_len(2, inner);
        self.bytes(&[(tag << 3) | 2])?;
        self.varint(len as u64)?;
        if !key.is_empty() {
            self.bytes_field(1, key.as_bytes())?;
        }
        self.bytes(&[(2 << 3) | 2])?;
        self.varint(inner as u64)?;
        self.bytes_field(1, value.as_bytes())
    }

    fn attr(
        &mut self,
        tag: u8,
        key: &str,
        item: Item<'_>,
        frame: &mut FrameReader<'_>,
        depth: u8,
    ) -> Option<()> {
        if let Item::Str(text) = item {
            return self.string_attr(tag, key, text);
        }
        let kv = self.begin(tag)?;
        if !key.is_empty() {
            self.bytes_field(1, key.as_bytes())?;
        }
        let value = self.begin(2)?;
        self.value(item, frame, depth)?;
        self.finish(value)?;
        self.finish(kv)
    }

    fn value(&mut self, item: Item<'_>, frame: &mut FrameReader<'_>, depth: u8) -> Option<()> {
        match item {
            Item::Null => Some(()),
            Item::Bool(b) => self.bytes(&[2 << 3, u8::from(b)]),
            Item::Int(n) => {
                self.bytes(&[3 << 3])?;
                self.varint(n as u64)
            }
            Item::Uint(n) => self.uint(n),
            Item::Float(n) => {
                self.bytes(&[(4 << 3) | 1])?;
                self.bytes(&n.to_le_bytes())
            }
            Item::Str(text) => self.bytes_field(1, text.as_bytes()),
            Item::Array if depth < MAX_OTLP_VALUE_DEPTH => {
                let array = self.begin(5)?;
                loop {
                    let item = frame.next()?;
                    if matches!(item, Item::ArrayEnd) {
                        break;
                    }
                    let elem = self.begin(1)?;
                    self.value(item, frame, depth + 1)?;
                    self.finish(elem)?;
                }
                self.finish(array)
            }
            Item::Object if depth < MAX_OTLP_VALUE_DEPTH => {
                let map = self.begin(6)?;
                loop {
                    match frame.next()? {
                        Item::ObjectEnd => break,
                        Item::Key(key) => self.attr(1, key, frame.next()?, frame, depth + 1)?,
                        _ => return None,
                    }
                }
                self.finish(map)
            }
            _ => None,
        }
    }
}

pub fn encode_captured(
    out: &mut Vec<u8>,
    ts: Timestamp,
    severity: Option<Severity>,
    context: &Attributes,
    frame: &[u8],
    record_len: usize,
) -> Option<()> {
    let (body, skip) = frame.split_at_checked(frame.len().checked_sub(context.len())?)?;
    let mut reader = FrameReader::new(body);
    let name = reader.text()?;
    let end = out.len().checked_add(record_len)?;
    let mut w = WireWriter { buf: out, end };
    let nanos = clamp_timestamp_nanos(ts);
    if nanos != 0 {
        w.bytes(&[(1 << 3) | 1])?;
        w.bytes(&nanos.to_le_bytes())?;
    }
    if let Some(severity) = severity {
        w.bytes(&[2 << 3, severity as u8])?;
        w.bytes_field(3, severity.text().as_bytes())?;
    }
    let (trace_id, span_id, flags) = promoted_trace_context(context);
    if let Some(flags) = flags
        && flags != 0
    {
        w.bytes(&[(8 << 3) | 5])?;
        w.bytes(&u32::from(flags).to_le_bytes())?;
    }
    if let Some(id) = trace_id {
        w.bytes_field(9, &decode_hex_bytes::<16>(id))?;
    }
    if let Some(id) = span_id {
        w.bytes_field(10, &decode_hex_bytes::<8>(id))?;
    }
    if !name.is_empty() {
        w.bytes_field(12, name.as_bytes())?;
    }
    for ((key, value), omit) in context.iter().zip(skip) {
        if *omit == 0 {
            w.string_attr(6, key, value)?;
        }
    }
    while !reader.is_empty() {
        let key = reader.text()?;
        match (key, reader.next()?) {
            ("message", Item::Str(text)) => {
                let body = w.begin(5)?;
                w.bytes_field(1, text.as_bytes())?;
                w.finish(body)?;
            }
            ("callsite", Item::Callsite(file, line)) => {
                w.string_attr(6, CODE_FILE_KEY, file)?;
                w.attr(6, CODE_LINE_KEY, Item::Uint(line), &mut reader, 0)?;
            }
            (_, item) => w.attr(6, key, item, &mut reader, 0)?,
        }
    }
    (w.buf.len() == end).then_some(())
}

#[cfg(test)]
pub(crate) struct EncodedRecord {
    pub record: Vec<u8>,
    pub res_len: usize,
}

#[cfg(test)]
pub(crate) fn encode_event(
    event: &daymark::Event<'_>,
    default_resource_attrs: &[(String, String)],
    max_single_event_bytes: usize,
    max_batch_bytes: usize,
) -> Result<EncodedRecord, String> {
    let mut buf = Vec::new();
    let res_len = resource_len(event.resource, default_resource_attrs);
    let (predicted, severity) = crate::frame::capture_event_frame(
        event,
        &mut buf,
        res_len,
        max_single_event_bytes,
        max_batch_bytes,
    )
    .map_err(|_| {
        format!(
            "captured OTLP log record '{}' exceeded limit ({max_single_event_bytes} bytes)",
            sanitize_diagnostic_snippet(event.name, 128),
        )
    })?;
    let mut record = Vec::with_capacity(predicted);
    encode_captured(
        &mut record,
        event.ts,
        severity,
        event.context,
        &buf,
        predicted,
    )
    .ok_or("invalid frame")?;
    Ok(EncodedRecord { record, res_len })
}

fn map_resource_key<'a>(resource: &Attributes, key: &'a str) -> &'a str {
    match key {
        "service" if resource.get("service.name").is_none() => "service.name",
        "version" if resource.get("service.version").is_none() => "service.version",
        "instance_id" if resource.get("service.instance.id").is_none() => "service.instance.id",
        "env"
            if resource.get("deployment.environment.name").is_none()
                && resource.get("deployment.environment").is_none() =>
        {
            "deployment.environment.name"
        }
        "region" if resource.get("cloud.region").is_none() => "cloud.region",
        other => other,
    }
}

fn map_default_key<'a>(defaults: &'a [(String, String)], key: &'a str) -> &'a str {
    let has_exact = |target: &str| defaults.iter().any(|(k, _)| k == target);
    match key {
        "service" if !has_exact("service.name") => "service.name",
        "version" if !has_exact("service.version") => "service.version",
        "instance_id" if !has_exact("service.instance.id") => "service.instance.id",
        "env"
            if !has_exact("deployment.environment.name")
                && !has_exact("deployment.environment") =>
        {
            "deployment.environment.name"
        }
        "region" if !has_exact("cloud.region") => "cloud.region",
        other => other,
    }
}

fn for_each_effective_resource_attr<'a>(
    resource: &'a Attributes,
    defaults: &'a [(String, String)],
    mut f: impl FnMut(&'a str, &'a str),
) {
    for (k, v) in resource.iter() {
        f(map_resource_key(resource, k), v);
    }
    for (dk, dv) in defaults {
        let mapped_default = map_default_key(defaults, dk.as_str());
        if !resource
            .iter()
            .any(|(rk, _)| map_resource_key(resource, rk) == mapped_default)
        {
            f(mapped_default, dv.as_str());
        }
    }
}

pub(crate) fn resource_len(resource: &Attributes, defaults: &[(String, String)]) -> usize {
    let mut len = 0usize;
    for_each_effective_resource_attr(resource, defaults, |k, v| {
        len = len.saturating_add(proto::string_kv_len(1, k, v));
    });
    len
}

pub(crate) fn encode_resource(
    resource: &Attributes,
    defaults: &[(String, String)],
) -> Option<proto::Resource> {
    let mut attributes = Vec::with_capacity(resource.len() + defaults.len());
    for_each_effective_resource_attr(resource, defaults, |k, v| {
        attributes.push(KeyValue::string(k, v));
    });
    (!attributes.is_empty()).then_some(proto::Resource { attributes })
}

pub(crate) fn attributes_queue_bytes(attributes: &Attributes) -> usize {
    const fn align_up_word(len: usize) -> usize {
        let word = std::mem::size_of::<usize>();
        (len + (word - 1)) & !(word - 1)
    }

    if attributes.is_empty() {
        return 0;
    }
    let word = std::mem::size_of::<usize>();
    let arc_header = 2 * word;
    let per_entry = 6 * word + 2 * arc_header;
    attributes.iter().fold(arc_header, |acc, (k, v)| {
        acc.saturating_add(per_entry)
            .saturating_add(align_up_word(k.len()))
            .saturating_add(align_up_word(v.len()))
    })
}

fn lookup_effective_resource_attr<'a>(
    resource: &'a Attributes,
    defaults: &'a [(String, String)],
    mapped_key: &str,
) -> Option<&'a str> {
    for (rk, rv) in resource.iter() {
        if map_resource_key(resource, rk) == mapped_key {
            return Some(rv);
        }
    }
    defaults
        .iter()
        .find(|(dk, _)| map_default_key(defaults, dk.as_str()) == mapped_key)
        .map(|(_, dv)| dv.as_str())
}

pub(crate) fn same_otlp_resource(
    a: &Attributes,
    b: &Attributes,
    defaults: &[(String, String)],
) -> bool {
    if a == b {
        return true;
    }
    a.iter().all(|(ak, av)| {
        lookup_effective_resource_attr(b, defaults, map_resource_key(a, ak)) == Some(av)
    }) && b.iter().all(|(bk, bv)| {
        lookup_effective_resource_attr(a, defaults, map_resource_key(b, bk)) == Some(bv)
    })
}

pub(crate) fn promoted_trace_context(
    context: &Attributes,
) -> (Option<&str>, Option<&str>, Option<u8>) {
    let trace_id = context.get(TRACE_ID_KEY).filter(|id| is_valid_trace_id(id));
    let span_id = trace_id.and_then(|_| context.get(SPAN_ID_KEY).filter(|id| is_valid_span_id(id)));
    let trace_flags =
        trace_id.and_then(|_| context.get(TRACE_FLAGS_KEY).and_then(parse_trace_flags));
    (trace_id, span_id, trace_flags)
}

pub(crate) fn skip_context_attr(
    shadowed: bool,
    key: &str,
    has_trace_id: bool,
    has_span_id: bool,
    has_trace_flags: bool,
    has_callsite: bool,
) -> bool {
    (has_trace_id && key == TRACE_ID_KEY)
        || (has_span_id && key == SPAN_ID_KEY)
        || (has_trace_flags && key == TRACE_FLAGS_KEY)
        || shadowed
        || (has_callsite && (key == CODE_FILE_KEY || key == CODE_LINE_KEY))
}

pub(crate) fn clamp_timestamp_nanos(ts: Timestamp) -> u64 {
    let raw_nanos = ts.as_nanosecond();
    u64::try_from(raw_nanos).unwrap_or(if raw_nanos < 0 { 0 } else { u64::MAX })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Severity {
    Trace = 1,
    Debug = 5,
    Info = 9,
    Warn = 13,
    Error = 17,
}

impl Severity {
    pub fn parse(level: &str) -> Option<Self> {
        match level {
            "trace" => Some(Self::Trace),
            "debug" => Some(Self::Debug),
            "info" => Some(Self::Info),
            "warn" => Some(Self::Warn),
            "error" => Some(Self::Error),
            _ => None,
        }
    }

    pub const fn text(self) -> &'static str {
        match self {
            Self::Trace => "TRACE",
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Error => "ERROR",
        }
    }
}

fn is_valid_trace_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    bytes.len() == 32 && bytes.iter().all(u8::is_ascii_hexdigit) && bytes.iter().any(|&b| b != b'0')
}

fn is_valid_span_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    bytes.len() == 16 && bytes.iter().all(u8::is_ascii_hexdigit) && bytes.iter().any(|&b| b != b'0')
}

fn parse_trace_flags(raw: &str) -> Option<u8> {
    if raw.len() != 2 || !raw.as_bytes().iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    u8::from_str_radix(raw, 16).ok()
}

fn decode_hex_bytes<const N: usize>(hex: &str) -> [u8; N] {
    let mut out = [0u8; N];
    let bytes = hex.as_bytes();
    debug_assert_eq!(bytes.len(), N * 2);
    for (dst, &[high, low]) in out.iter_mut().zip(bytes.as_chunks::<2>().0) {
        *dst = (hex_nibble(high) << 4) | hex_nibble(low);
    }
    out
}

const fn hex_nibble(b: u8) -> u8 {
    match b {
        b'0'..=b'9' => b - b'0',
        b'a'..=b'f' => b - b'a' + 10,
        b'A'..=b'F' => b - b'A' + 10,
        _ => 0,
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BatchAck {
    pub accepted: u64,
    pub rejected: u64,
    pub partial_error: Option<String>,
}

pub(crate) fn parse_otlp_response(
    status: u16,
    body: &[u8],
    expected_records: usize,
    redact_response_body: bool,
) -> Result<BatchAck, String> {
    if status != 200 {
        if redact_response_body {
            return Err(format!("unexpected status {status}"));
        }
        let snippet = sanitize_diagnostic_snippet(&String::from_utf8_lossy(body), 256);
        return Err(format!("unexpected status {status}: {snippet}"));
    }
    proto::parse_otlp_protobuf_response(body, expected_records, redact_response_body)
}

pub(crate) fn build_partial_ack(
    expected_records: usize,
    rejected_raw: u64,
    error_msg: Option<String>,
) -> BatchAck {
    let expected = expected_records as u64;
    let rejected = rejected_raw.min(expected);
    let accepted = expected - rejected;
    let partial_error = if rejected > 0 || error_msg.is_some() {
        Some(match error_msg {
            Some(msg) => {
                format!("OTLP partial success: rejected {rejected}/{expected} log record(s): {msg}")
            }
            None => format!("OTLP partial success: rejected {rejected}/{expected} log record(s)"),
        })
    } else {
        None
    };
    BatchAck {
        accepted,
        rejected,
        partial_error,
    }
}

pub(crate) fn sanitize_diagnostic_snippet(raw: &str, max_bytes: usize) -> String {
    let mut out = String::with_capacity(raw.len().min(max_bytes + 3));
    for ch in raw.chars() {
        let mapped = if ch.is_control() { ' ' } else { ch };
        if out.len() + mapped.len_utf8() > max_bytes {
            out.push_str("...");
            break;
        }
        out.push(mapped);
    }
    out
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::fmt;

    use daymark::Event;
    use daymark::Fields;
    use daymark::Value;
    use prost::Message as _;
    use serde::Serialize;
    use serde::ser::SerializeMap as _;
    use serde_json::json;

    use super::*;
    use crate::frame::CaptureError;
    use crate::frame::capture_event_frame;
    use crate::proto::AnyValue;
    use crate::proto::LogRecord;
    use crate::proto::any_value;

    #[test]
    fn canonical_resources_and_trace_promotion() {
        let defaults = vec![("service.name".into(), "api".into())];
        let alias =
            serde_json::from_value(json!({"service":"api","instance_id":"worker"})).unwrap();
        let canonical = serde_json::from_value(json!({"service.instance.id":"worker"})).unwrap();
        assert!(same_otlp_resource(&alias, &canonical, &defaults));
        assert!(!same_otlp_resource(&alias, &canonical, &[]));

        let context = serde_json::from_value(json!({
            "trace_id":"00000000000000000000000000000000",
            "span_id":"00f067aa0bc902b7",
            "trace_flags":"01",
            "code.file.path":"x".repeat(300),
        }))
        .unwrap();
        let location = json!({"file":"a.rs", "line":123});
        let event = Event {
            ts: Timestamp::new(-1, 0).unwrap(),
            name: "rpc.retry",
            resource: &alias,
            context: &context,
            body: Fields(&[("callsite", Value::serde(&location))]),
        };
        let encoded = encode_event(&event, &defaults, 256, 1024).unwrap();
        let record = LogRecord::decode(encoded.record.as_slice()).unwrap();
        assert_eq!(record.time_unix_nano, 0);
        assert_eq!(record.severity_number, 0);
        assert!(record.severity_text.is_empty());
        assert!(record.trace_id.is_empty() && record.span_id.is_empty());
        assert_eq!(record.flags, 0);
        assert_eq!(
            record
                .attributes
                .iter()
                .find(|a| a.key == CODE_FILE_KEY)
                .unwrap()
                .value,
            Some(AnyValue::string("a.rs"))
        );
        assert_eq!(
            record
                .attributes
                .iter()
                .filter(|a| a.key == CODE_FILE_KEY)
                .count(),
            1
        );
        assert_eq!(record.attributes.len(), 5);
    }

    #[test]
    fn only_conventional_body_levels_become_severity() {
        let empty = Attributes::default();
        let context: Attributes = serde_json::from_value(json!({"level": "tenant"})).unwrap();
        let encode = |body: Fields<'_>| {
            let event = Event {
                ts: Timestamp::UNIX_EPOCH,
                name: "query.finished",
                resource: &empty,
                context: &context,
                body,
            };
            let encoded = encode_event(&event, &[], 256, 1024).unwrap();
            LogRecord::decode(encoded.record.as_slice()).unwrap()
        };

        for (level, number, text) in [
            ("trace", 1, "TRACE"),
            ("debug", 5, "DEBUG"),
            ("info", 9, "INFO"),
            ("warn", 13, "WARN"),
            ("error", 17, "ERROR"),
        ] {
            let record = encode(Fields(&[("level", level.into())]));
            assert_eq!(record.severity_number, number);
            assert_eq!(record.severity_text, text);
            assert!(record.attributes.is_empty());
        }
        let record = encode(Fields(&[("level", Value::serde(&"warn"))]));
        assert_eq!(record.severity_number, 13);
        assert!(record.attributes.is_empty());
        for (body, expected) in [
            (Fields(&[]), any_value::Value::String("tenant".into())),
            (
                Fields(&[("level", "WARN".into())]),
                any_value::Value::String("WARN".into()),
            ),
            (
                Fields(&[("level", "audit".into())]),
                any_value::Value::String("audit".into()),
            ),
            (
                Fields(&[("level", "error".into()), ("level", 42.into())]),
                any_value::Value::Int(42),
            ),
        ] {
            let record = encode(body);
            assert_eq!(record.severity_number, 0);
            assert!(record.severity_text.is_empty());
            assert_eq!(record.attributes.len(), 1);
            assert_eq!(record.attributes[0].key, "level");
            assert_eq!(
                record.attributes[0].value.as_ref().unwrap().value,
                Some(expected)
            );
        }
        let record = encode(Fields(&[(
            "level",
            Value::Object(&[("name", "warn".into())]),
        )]));
        assert_eq!(record.severity_number, 0);
        assert_eq!(record.attributes[0].key, "level");
        let Some(any_value::Value::Kvlist(object)) =
            &record.attributes[0].value.as_ref().unwrap().value
        else {
            panic!()
        };
        assert_eq!(object.values[0].value, Some(AnyValue::string("warn")));
    }

    #[test]
    fn oversized_display_stops_on_the_first_chunk() {
        struct Huge(Cell<u32>);

        impl fmt::Display for Huge {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                let chunk = "x".repeat(1024);
                for _ in 0..1000 {
                    self.0.set(self.0.get() + 1);
                    f.write_str(&chunk)?;
                }
                Ok(())
            }
        }

        let value = Huge(Cell::new(0));
        let empty = Attributes::default();
        let event = Event {
            ts: Timestamp::now(),
            name: "oversize",
            resource: &empty,
            context: &empty,
            body: Fields(&[("message", Value::Fmt(format_args!("{value}")))]),
        };
        assert_eq!(
            capture_event_frame(&event, &mut Vec::new(), 0, 256, 4096),
            Err(CaptureError::Oversize)
        );
        assert_eq!(value.0.get(), 1);
    }

    #[test]
    fn invalid_field_preserves_the_record() {
        struct Invalid;

        impl Serialize for Invalid {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut map = serializer.serialize_map(None)?;
                map.serialize_entry("partial", &[1, 2])?;
                Err(serde::ser::Error::custom("interrupted"))
            }
        }

        let empty = Attributes::default();
        let event = Event {
            ts: Timestamp::now(),
            name: "query.finished",
            resource: &empty,
            context: &empty,
            body: Fields(&[
                ("rows", 42.into()),
                ("stats", Value::serde(&Invalid)),
                ("outcome", "ok".into()),
            ]),
        };
        let encoded = encode_event(&event, &[], 256, 1024).unwrap();
        let record = LogRecord::decode(encoded.record.as_slice()).unwrap();
        assert_eq!(
            record.attributes,
            [
                KeyValue::new(
                    "rows",
                    AnyValue {
                        value: Some(any_value::Value::Int(42))
                    }
                ),
                KeyValue::new("stats", AnyValue { value: None }),
                KeyValue::string("outcome", "ok"),
            ]
        );
    }

    #[test]
    fn exact_record_and_envelope_limits() {
        #[derive(Serialize)]
        enum Input {
            Plain,
            Scalar(u64),
            Pair(i64, bool),
            Structured { x: Option<&'static str> },
        }
        let variants = [
            Input::Plain,
            Input::Scalar(u64::MAX),
            Input::Pair(-1, true),
            Input::Structured { x: Some("x") },
        ];
        let empty = Attributes::default();
        let error = json!({"message":"x".repeat(125),"code":500});
        let callsite = json!({"file":"src/main.rs","line":126});
        let event = Event {
            ts: Timestamp::now(),
            name: "rpc.failed",
            resource: &empty,
            context: &empty,
            body: Fields(&[
                ("level", "error".into()),
                ("error", Value::serde(&error)),
                ("callsite", Value::serde(&callsite)),
            ]),
        };
        let encoded = encode_event(&event, &[], 257, 1024).unwrap();
        assert_eq!(encoded.record.len(), 257);
        assert!(capture_event_frame(&event, &mut Vec::new(), 0, 256, 1024).is_err());
        for n in [0, 1, 125, 127, 128, 129, 16_383, 16_384] {
            let text = "x".repeat(n);
            let stats = json!({"abcdefghij": [null, true, {}, -3, 128], "": 0});
            let event = Event {
                body: Fields(&[
                    ("level", "error".into()),
                    ("message", Value::Fmt(format_args!("{text}"))),
                    ("stats", Value::serde(&stats)),
                    ("variants", Value::serde(&variants)),
                ]),
                ..event
            };
            let encoded = encode_event(&event, &[], 65536, 65536).unwrap();
            let limit = encoded.record.len();
            let batch = proto::standalone_logs_batch_len(encoded.res_len, limit);
            let mut buf = Vec::new();
            assert_eq!(
                capture_event_frame(&event, &mut buf, 0, limit, batch),
                Ok((limit, Some(Severity::Error)))
            );
            assert!(capture_event_frame(&event, &mut buf, 0, limit - 1, batch).is_err());
            assert!(capture_event_frame(&event, &mut buf, 0, limit, batch - 1).is_err());
        }
    }
}
