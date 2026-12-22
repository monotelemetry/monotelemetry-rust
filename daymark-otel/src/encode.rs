use daymark::Baggage;
use daymark::Event;
use opentelemetry::SpanId;
use opentelemetry::TraceId;
use opentelemetry::logs::Severity;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::InstrumentationScope;
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::logs::v1::ResourceLogs;
use opentelemetry_proto::tonic::logs::v1::ScopeLogs;
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;

use crate::queue::QueuedEvent;
use crate::value::Capture;
use crate::value::CaptureError;
use crate::value::attribute;
use crate::value::string;

const CODE_FILE_KEY: &str = "code.file.path";
const CODE_LINE_KEY: &str = "code.line.number";

fn resource_key<'a>(resource: &Baggage, key: &'a str) -> &'a str {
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

fn resource(local: &Baggage, defaults: &Baggage) -> Option<Resource> {
    if local.is_empty() && defaults.is_empty() {
        return None;
    }
    let mut attributes = Vec::<KeyValue>::with_capacity(local.len() + defaults.len());
    for source in [local, defaults] {
        for (key, value) in source.iter() {
            let key = resource_key(source, key);
            if attributes.iter().any(|attr| attr.key == key) {
                continue;
            }
            attributes.push(attribute(key, string(value)));
        }
    }
    attributes.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    Some(Resource {
        attributes,
        ..Default::default()
    })
}

fn callsite(value: &AnyValue) -> Option<(&str, i64)> {
    let Value::KvlistValue(object) = value.value.as_ref()? else {
        return None;
    };
    let mut file = None;
    let mut line = None;
    for field in &object.values {
        match (field.key.as_str(), field.value.as_ref()?.value.as_ref()?) {
            ("file", Value::StringValue(text)) if file.is_none() => file = Some(text.as_str()),
            ("line", Value::IntValue(n)) if line.is_none() && *n >= 0 => line = Some(*n),
            _ => return None,
        }
    }
    Some((file?, line?))
}

fn severity(text: &str) -> Option<Severity> {
    match text {
        "trace" => Some(Severity::Trace),
        "debug" => Some(Severity::Debug),
        "info" => Some(Severity::Info),
        "warn" => Some(Severity::Warn),
        "error" => Some(Severity::Error),
        _ => None,
    }
}

pub fn capture_event(
    event: &Event<'_>,
    max_record_bytes: usize,
    max_batch_bytes: usize,
) -> Result<QueuedEvent, CaptureError> {
    let limit = max_record_bytes.min(max_batch_bytes);
    if event.name.len() > limit {
        return Err(CaptureError::Oversize);
    }
    let mut record = LogRecord {
        time_unix_nano: event.ts.as_nanosecond().clamp(0, u64::MAX.into()) as u64,
        event_name: event.name.to_owned(),
        attributes: Vec::with_capacity((event.context.len() + event.body.len()).min(256)),
        ..Default::default()
    };
    let mut has_flags = false;
    if let Some(raw) = event.context.get("trace_id")
        && raw.len() == 32
        && raw.bytes().all(|ch| ch.is_ascii_hexdigit())
        && let Ok(id) = TraceId::from_hex(raw)
        && id != TraceId::INVALID
    {
        record.trace_id = id.to_bytes().to_vec();
        if let Some(raw) = event.context.get("span_id")
            && raw.len() == 16
            && raw.bytes().all(|ch| ch.is_ascii_hexdigit())
            && let Ok(id) = SpanId::from_hex(raw)
            && id != SpanId::INVALID
        {
            record.span_id = id.to_bytes().to_vec();
        }
        if let Some(raw) = event.context.get("trace_flags")
            && raw.len() == 2
            && raw.bytes().all(|ch| ch.is_ascii_hexdigit())
            && let Ok(flags) = u8::from_str_radix(raw, 16)
        {
            record.flags = u32::from(flags);
            has_flags = true;
        }
    }

    let mut capture = Capture::new(limit);
    let mut has_callsite = false;
    for (key, field) in event.body.unique() {
        if key.len() > limit {
            return Err(CaptureError::Oversize);
        }
        let value = capture.read(field)?;
        if let Some(Value::StringValue(text)) = &value.value {
            if key == "message" {
                record.body = Some(value);
                continue;
            }
            if key == "level"
                && let Some(level) = severity(text)
            {
                record.severity_number = level as i32;
                record.severity_text = level.name().to_owned();
                continue;
            }
        }
        if key == "callsite"
            && event.body.get(CODE_FILE_KEY).is_none()
            && event.body.get(CODE_LINE_KEY).is_none()
            && let Some((file, line)) = callsite(&value)
        {
            has_callsite = true;
            record
                .attributes
                .push(attribute(CODE_FILE_KEY, string(file)));
            record.attributes.push(attribute(
                CODE_LINE_KEY,
                AnyValue {
                    value: Some(Value::IntValue(line)),
                },
            ));
            continue;
        }
        record.attributes.push(attribute(key, value));
    }
    let body_fields = record.attributes.len();
    for (key, value) in event.context.iter() {
        if event.body.get(key).is_some()
            || (key == "trace_id" && !record.trace_id.is_empty())
            || (key == "span_id" && !record.span_id.is_empty())
            || (key == "trace_flags" && has_flags)
            || (has_callsite && matches!(key, CODE_FILE_KEY | CODE_LINE_KEY))
        {
            continue;
        }
        if key.len() + value.len() > limit {
            return Err(CaptureError::Oversize);
        }
        record.attributes.push(attribute(key, string(value)));
    }
    record.attributes.rotate_left(body_fields);
    let record_len = record.encoded_len();
    if record_len > limit {
        return Err(CaptureError::Oversize);
    }
    record.attributes.shrink_to_fit();
    let resource_bytes = event
        .resource
        .iter()
        .map(|(k, v)| k.len() + v.len())
        .sum::<usize>();
    let queue_bytes = size_of::<QueuedEvent>()
        + record.attributes.capacity() * size_of::<KeyValue>()
        + capture.nested_bytes
        + record_len
        + resource_bytes;
    if resource_bytes > max_batch_bytes - record_len {
        return Err(CaptureError::Oversize);
    }
    Ok(QueuedEvent {
        seq: 0,
        resource: event.resource.clone(),
        record,
        encoded_len: record_len,
        queue_bytes,
    })
}

fn group(resource: Option<Resource>, records: Vec<LogRecord>) -> ResourceLogs {
    ResourceLogs {
        resource,
        scope_logs: vec![ScopeLogs {
            scope: Some(InstrumentationScope {
                name: "daymark".into(),
                version: env!("CARGO_PKG_VERSION").into(),
                ..Default::default()
            }),
            log_records: records,
            ..Default::default()
        }],
        ..Default::default()
    }
}

pub fn batches(
    entries: Vec<QueuedEvent>,
    defaults: &Baggage,
    limit: usize,
) -> impl Iterator<Item = Result<(Vec<u8>, usize), String>> + use<> {
    let mut request = ExportLogsServiceRequest::default();
    let mut last = None;
    let mut index = 0;
    for entry in entries {
        if last.as_ref() != Some(&entry.resource) {
            let resource = resource(&entry.resource, defaults);
            index = match request
                .resource_logs
                .iter()
                .rposition(|g| g.resource == resource)
            {
                Some(index) => index,
                None => {
                    request.resource_logs.push(group(resource, Vec::new()));
                    request.resource_logs.len() - 1
                }
            };
            last = Some(entry.resource);
        }
        request.resource_logs[index].scope_logs[0]
            .log_records
            .push(entry.record);
    }
    let mut pending = vec![request];
    std::iter::from_fn(move || {
        let mut request = pending.pop()?;
        while request.encoded_len() > limit {
            let groups = &mut request.resource_logs;
            let tail = if groups.len() > 1 {
                groups.split_off(groups.len() / 2)
            } else {
                let logs = &mut groups[0];
                let records = &mut logs.scope_logs[0].log_records;
                if records.len() == 1 {
                    let name = sanitize_diagnostic_snippet(&records[0].event_name, 128);
                    return Some(Err(format!(
                        "OTLP record '{name}' exceeded batch size limit ({limit} bytes)"
                    )));
                }
                let rest = records.split_off(records.len() / 2);
                vec![group(logs.resource.clone(), rest)]
            };
            pending.push(ExportLogsServiceRequest {
                resource_logs: tail,
            });
        }
        let count = request
            .resource_logs
            .iter()
            .map(|group| group.scope_logs[0].log_records.len())
            .sum();
        Some(Ok((request.encode_to_vec(), count)))
    })
}

#[derive(Debug, PartialEq, Eq)]
pub struct BatchAck {
    pub accepted: u64,
    pub rejected: u64,
    pub partial_error: Option<String>,
}

pub fn parse_otlp_response(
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
    let resp = ExportLogsServiceResponse::decode(body)
        .map_err(|err| format!("invalid OTLP protobuf response: {err}"))?;
    let partial = resp.partial_success.unwrap_or_default();
    let rejected = u64::try_from(partial.rejected_log_records)
        .map_err(|_| "invalid OTLP protobuf response: rejected count must be non-negative")?
        .min(expected_records as u64);
    let partial_error = if rejected == 0 && partial.error_message.is_empty() {
        None
    } else {
        let mut message =
            format!("OTLP partial success: rejected {rejected}/{expected_records} log record(s)");
        if !partial.error_message.is_empty() {
            if redact_response_body {
                message.push_str(": collector reported partial rejection");
            } else {
                message.push_str(": ");
                message.push_str(&sanitize_diagnostic_snippet(&partial.error_message, 256));
            }
        }
        Some(message)
    };
    Ok(BatchAck {
        accepted: expected_records as u64 - rejected,
        rejected,
        partial_error,
    })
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

    use daymark::Fields;
    use daymark::Timestamp;
    use daymark::Value;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsPartialSuccess;
    use opentelemetry_proto::tonic::common::v1::any_value;
    use serde::Serialize;
    use serde::ser::SerializeMap as _;
    use serde_json::Map as JsonMap;
    use serde_json::Value as JsonValue;
    use serde_json::json;

    use super::*;

    fn record(event: &Event<'_>, defaults: &Baggage) -> LogRecord {
        let entry = capture_event(event, 256, 1024).unwrap();
        let (wire, _) = batches(vec![entry], defaults, 1024)
            .next()
            .unwrap()
            .unwrap();
        let mut decoded = ExportLogsServiceRequest::decode(wire.as_slice()).unwrap();
        decoded.resource_logs[0].scope_logs[0]
            .log_records
            .pop()
            .unwrap()
    }

    #[test]
    fn canonical_resources_and_trace_promotion() {
        let defaults = Baggage::new().with("service.name", "api");
        let alias = Baggage::new()
            .with("service", "api")
            .with("instance_id", "worker");
        let canonical = Baggage::new().with("service.instance.id", "worker");
        assert_eq!(resource(&alias, &defaults), resource(&canonical, &defaults));
        assert_ne!(
            resource(&alias, &Baggage::new()),
            resource(&canonical, &Baggage::new())
        );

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
        let record = record(&event, &defaults);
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
            Some(string("a.rs"))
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
        let empty = Baggage::default();
        let context: Baggage = serde_json::from_value(json!({"level": "tenant"})).unwrap();
        let encode = |body: Fields<'_>| {
            let event = Event {
                ts: Timestamp::UNIX_EPOCH,
                name: "query.finished",
                resource: &empty,
                context: &context,
                body,
            };
            record(&event, &empty)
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
            (Fields(&[]), any_value::Value::StringValue("tenant".into())),
            (
                Fields(&[("level", "WARN".into())]),
                any_value::Value::StringValue("WARN".into()),
            ),
            (
                Fields(&[("level", "audit".into())]),
                any_value::Value::StringValue("audit".into()),
            ),
            (
                Fields(&[("level", "error".into()), ("level", 42.into())]),
                any_value::Value::IntValue(42),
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
        let Some(any_value::Value::KvlistValue(object)) =
            &record.attributes[0].value.as_ref().unwrap().value
        else {
            panic!()
        };
        assert_eq!(object.values[0].value, Some(string("warn")));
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
        let empty = Baggage::default();
        let event = Event {
            ts: Timestamp::now(),
            name: "oversize",
            resource: &empty,
            context: &empty,
            body: Fields(&[("message", Value::Fmt(format_args!("{value}")))]),
        };
        assert_eq!(
            capture_event(&event, 256, 4096).unwrap_err(),
            CaptureError::Oversize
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

        let empty = Baggage::default();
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
        let record = record(&event, &empty);
        assert_eq!(
            record.attributes,
            [
                attribute(
                    "rows",
                    AnyValue {
                        value: Some(any_value::Value::IntValue(42))
                    }
                ),
                attribute("stats", AnyValue { value: None }),
                attribute("outcome", string("ok")),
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
        let empty = Baggage::default();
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
        let entry = capture_event(&event, 257, 1024).unwrap();
        assert_eq!(entry.record.encoded_len(), 257);
        assert!(capture_event(&event, 256, 1024).is_err());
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
            let entry = capture_event(&event, 65536, 65536).unwrap();
            let limit = entry.record.encode_to_vec().len();
            let batch = batches(vec![entry], &empty, 65536)
                .next()
                .unwrap()
                .unwrap()
                .0
                .len();
            let entry = capture_event(&event, limit, batch).unwrap();
            assert!(batches(vec![entry], &empty, batch).next().unwrap().is_ok());
            assert!(capture_event(&event, limit - 1, batch).is_err());
            let entry = capture_event(&event, limit, batch - 1).unwrap();
            assert!(
                batches(vec![entry], &empty, batch - 1)
                    .next()
                    .unwrap()
                    .is_err()
            );
        }
    }

    #[test]
    fn split_batches_keep_valid_records_on_both_sides_of_an_oversized_resource() {
        let empty = Baggage::new();
        let entry = |service: &str, name: &str| {
            let event = Event {
                ts: Timestamp::UNIX_EPOCH,
                name,
                resource: &empty.with("service", service),
                context: &empty,
                body: Fields::default(),
            };
            capture_event(&event, 1024, 1024).unwrap()
        };
        let (single, _) = batches(vec![entry("a", "one")], &empty, 1024)
            .next()
            .unwrap()
            .unwrap();
        let entries = vec![
            entry("a", "one"),
            entry("a", "two"),
            entry("too long", "big"),
            entry("b", "end"),
        ];
        let mut names = Vec::new();
        let mut errors = Vec::new();
        for batch in batches(entries, &empty, single.len()) {
            match batch {
                Ok((bytes, count)) => {
                    assert_eq!(count, 1);
                    assert_eq!(bytes.len(), single.len());
                    let request = ExportLogsServiceRequest::decode(bytes.as_slice()).unwrap();
                    let record = &request.resource_logs[0].scope_logs[0].log_records[0];
                    names.push(record.event_name.clone());
                }
                Err(error) => errors.push(error),
            }
        }
        assert_eq!(names, ["one", "two", "end"]);
        assert_eq!(errors.len(), 1);
        assert!(errors[0].contains("'big'"));
    }

    #[test]
    fn official_log_record_preserves_fields_and_trace_context() {
        let res = Baggage::new().with("service", "checkout");
        let defaults = Baggage::new().with("deployment.environment", "prod");
        let context: Baggage = serde_json::from_value(serde_json::json!({
            "tenant_id":"acme",
            "trace_id":"4bf92f3577b34da6a3ce929d0e0e4736",
            "trace_flags":"01",
            "span_id":"00f067aa0bc902b7",
        }))
        .unwrap();
        let error = serde_json::json!({"type":"TimeoutError"});
        let ev = Event {
            ts: Timestamp::new(1_797_750_800, 123_456_789).unwrap(),
            name: "checkout.failed",
            resource: &res,
            context: &context,
            body: Fields(&[
                ("level", "error".into()),
                ("message", "order failed".into()),
                (
                    "callsite",
                    Value::Object(&[("file", "checkout.rs".into()), ("line", 42.into())]),
                ),
                ("u64_hi", ((i64::MAX as u64) + 1).into()),
                ("huge_u64", u64::MAX.into()),
                ("neg_int", (-42).into()),
                ("ratio", 0.5.into()),
                ("nan_val", Value::Float(f64::NAN)),
                ("empty_str", "".into()),
                ("zero_int", 0.into()),
                ("flag_false", false.into()),
                ("tags", Value::serde(&(Some("vip"), Option::<String>::None))),
                ("error", Value::serde(&error)),
            ]),
        };

        let entry = capture_event(&ev, 65536, 65536).unwrap();
        let (payload, _) = batches(vec![entry], &defaults, 65536)
            .next()
            .unwrap()
            .unwrap();
        let decoded = ExportLogsServiceRequest::decode(payload.as_slice()).unwrap();
        let rl = &decoded.resource_logs[0];
        assert_eq!(
            rl.resource.as_ref().unwrap().attributes,
            [
                attribute("deployment.environment", string("prod")),
                attribute("service.name", string("checkout")),
            ]
        );
        let sl = &rl.scope_logs[0];
        assert_eq!(sl.scope.as_ref().unwrap().name, "daymark");
        let lr = &sl.log_records[0];
        assert_eq!(lr.time_unix_nano, 1_797_750_800_123_456_789);
        assert_eq!(
            (lr.severity_number, lr.severity_text.as_str()),
            (17, "ERROR")
        );
        assert_eq!(lr.body, Some(string("order failed")));
        assert_eq!((lr.flags, lr.trace_id.len(), lr.span_id.len()), (1, 16, 8));
        assert_eq!(lr.event_name, "checkout.failed");

        let attr = |k: &str| {
            lr.attributes
                .iter()
                .find(|kv| kv.key == k)
                .and_then(|kv| kv.value.as_ref())
                .unwrap()
        };
        assert_eq!(attr("tenant_id"), &string("acme"));
        assert_eq!(attr("empty_str"), &string(""));
        assert_eq!(attr("zero_int").value, Some(any_value::Value::IntValue(0)));
        assert_eq!(
            attr("flag_false").value,
            Some(any_value::Value::BoolValue(false))
        );
        assert_eq!(attr("u64_hi"), &string(((i64::MAX as u64) + 1).to_string()));
        assert_eq!(attr("huge_u64"), &string(u64::MAX.to_string()));
        assert_eq!(
            attr("ratio").value,
            Some(any_value::Value::DoubleValue(0.5))
        );
        assert_eq!(attr("nan_val"), &AnyValue::default());
        assert_eq!(attr("code.file.path"), &string("checkout.rs"));
        assert_eq!(
            attr("code.line.number").value,
            Some(any_value::Value::IntValue(42))
        );
        assert!(matches!(
            attr("tags").value,
            Some(any_value::Value::ArrayValue(_))
        ));
        assert!(matches!(
            attr("error").value,
            Some(any_value::Value::KvlistValue(_))
        ));
        assert!(
            !lr.attributes
                .iter()
                .any(|kv| matches!(kv.key.as_str(), "trace_id" | "span_id" | "trace_flags"))
        );
    }

    #[test]
    fn nested_values_fit_the_official_decoder_depth_limit() {
        let mut deep_obj = JsonValue::String("leaf".to_owned());
        for _ in 0..64 {
            let mut m = JsonMap::new();
            m.insert("n".to_owned(), deep_obj);
            deep_obj = JsonValue::Object(m);
        }
        let mut leaf_24 = JsonValue::String("LEAF_24".to_owned());
        for _ in 0..24 {
            leaf_24 = JsonValue::Array(vec![leaf_24]);
        }
        let empty = Baggage::new();
        let event = Event {
            ts: Timestamp::UNIX_EPOCH,
            name: "deep.nested",
            resource: &empty,
            context: &empty,
            body: Fields(&[
                ("deep_obj", Value::serde(&deep_obj)),
                ("exact24", Value::serde(&leaf_24)),
            ]),
        };
        let entry = capture_event(&event, 65536, 65536).unwrap();
        let (payload, _) = batches(vec![entry], &empty, 65536).next().unwrap().unwrap();
        assert!(payload.windows(7).any(|w| w == b"LEAF_24"));
        ExportLogsServiceRequest::decode(payload.as_slice()).unwrap();
    }

    #[test]
    fn test_protobuf_response_decoder() {
        assert_eq!(
            parse_otlp_response(200, b"", 4, false).unwrap(),
            BatchAck {
                accepted: 4,
                rejected: 0,
                partial_error: None,
            }
        );
        let resp = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: 2,
                error_message: "bad".to_owned(),
            }),
        }
        .encode_to_vec();
        let ack = parse_otlp_response(200, &resp, 5, false).unwrap();
        assert_eq!((ack.accepted, ack.rejected), (3, 2));
        assert!(ack.partial_error.unwrap().contains("bad"));
        assert!(
            !parse_otlp_response(200, &resp, 5, true)
                .unwrap()
                .partial_error
                .unwrap()
                .contains("bad")
        );
        assert_eq!(
            parse_otlp_response(200, &resp, 1, false).unwrap().rejected,
            1
        );

        let neg = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: -1,
                error_message: String::new(),
            }),
        }
        .encode_to_vec();
        assert!(parse_otlp_response(200, &neg, 5, false).is_err());
        for bad in [
            &[0x0a, 0x10, 0x01][..],
            &[0x08, 0x00],
            &[0x0a, 0x02, 0x0a, 0x00],
        ] {
            assert!(parse_otlp_response(200, bad, 5, false).is_err());
        }
    }
}
