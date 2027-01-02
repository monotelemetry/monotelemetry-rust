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

use std::io::Read as _;
use std::time::Duration;

use flate2::read::GzDecoder;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::ScopedExt;
use monotelemetry::Sink;
use monotelemetry_opentelemetry::OpenTelemetrySink;
use monotelemetry_opentelemetry::opentelemetry::Context;
use monotelemetry_opentelemetry::opentelemetry_sdk::logs::SdkLoggerProvider;
use monotelemetry_test::Recorder;
use monotelemetry_tracecontext::TraceIdSink;
use opentelemetry_otlp::Compression;
use opentelemetry_otlp::LogExporter;
use opentelemetry_otlp::WithExportConfig as _;
use opentelemetry_otlp::WithHttpConfig as _;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use propagation::Protocols;
use prost::Message;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::io::BufReader;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::oneshot;

const TIMEOUT: Duration = Duration::from_secs(3);

fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()
        .unwrap()
}

fn attribute<'a>(attributes: &'a [KeyValue], key: &str) -> &'a Value {
    attributes
        .iter()
        .find(|attr| attr.key == key)
        .and_then(|attr| attr.value.as_ref()?.value.as_ref())
        .unwrap_or_else(|| panic!("missing attribute {key}"))
}

async fn receive(stream: TcpStream, records: &mut Vec<LogRecord>) {
    let mut io = BufReader::new(stream);
    let mut line = String::new();
    io.read_line(&mut line).await.unwrap();
    let health = line.starts_with("GET /health ");
    assert!(health || line.starts_with("POST /v1/logs "));
    let mut size = None;
    loop {
        line.clear();
        assert!(io.read_line(&mut line).await.unwrap() > 0);
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            size = Some(value.trim().parse::<usize>().unwrap());
        }
    }
    if health {
        io.get_mut()
            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        return;
    }
    let mut compressed = vec![0; size.unwrap()];
    io.read_exact(&mut compressed).await.unwrap();
    let mut raw = Vec::new();
    GzDecoder::new(&compressed[..])
        .read_to_end(&mut raw)
        .unwrap();
    let mut request = ExportLogsServiceRequest::decode(raw.as_slice()).unwrap();
    let resource_logs = &mut request.resource_logs[0];
    let resource = resource_logs.resource.as_ref().unwrap();
    assert_eq!(
        attribute(&resource.attributes, "service.name"),
        &Value::StringValue("ingest".into())
    );
    for logs in &mut resource_logs.scope_logs {
        let scope = &logs.scope.as_ref().unwrap().name;
        for record in &logs.log_records {
            assert!(!scope.is_empty());
            if record.severity_text.is_empty() {
                assert_eq!(scope, "monotelemetry");
                assert_eq!(
                    attribute(&record.attributes, "source.component"),
                    &Value::StringValue(module_path!().into())
                );
            } else {
                assert!(
                    record
                        .attributes
                        .iter()
                        .all(|a| a.key != "source.component")
                );
            }
        }
        records.append(&mut logs.log_records);
    }
    let response = b"HTTP/1.1 200 OK\r\n\
                     Content-Type: application/x-protobuf\r\n\
                     Content-Length: 0\r\n\
                     Connection: close\r\n\r\n";
    io.get_mut().write_all(response).await.unwrap();
}

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, mut stopped) = oneshot::channel();
    let collector = tokio::spawn(async move {
        let mut records = Vec::new();
        loop {
            tokio::select! {
                connection = listener.accept() => receive(connection.unwrap().0, &mut records).await,
                _ = &mut stopped => return records,
            }
        }
    });
    let exporter = tokio::task::spawn_blocking(move || {
        LogExporter::builder()
            .with_http()
            .with_endpoint(format!("http://{addr}/v1/logs"))
            .with_compression(Compression::Gzip)
            .with_timeout(TIMEOUT)
            .build()
    })
    .await
    .unwrap()
    .unwrap();
    let emitter = Emitter::builder().source("service", "ingest");
    let (export, provider) = OpenTelemetrySink::from_source(
        emitter.as_ref(),
        SdkLoggerProvider::builder().with_batch_exporter(exporter),
    );
    let memory = Recorder::default();
    let outputs: Vec<Box<dyn Sink>> = vec![Box::new(export), Box::new(memory.clone())];
    let request = Scope::current().with(emitter.sink(TraceIdSink::new(outputs)).build());
    monotelemetry_log::install().unwrap();
    monotelemetry_tracing::install().unwrap();

    async {
        http_client()
            .get(format!("http://{addr}/health"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    .in_scope(request.clone())
    .await;

    let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let incoming = Protocols::default().receive(&request, |name| {
        (name == "traceparent").then_some(parent.as_bytes())
    });
    async {
        monotelemetry::event!("ingest.started");
        log::info!(target: "db::pool", rows = 1_000u64; "read batch");
        let refresh = async {
            let _span = tracing::info_span!("refresh", pool = "ingest").entered();
            let error = std::io::Error::other("offline");
            tracing::warn!(
                name: "retry",
                target: "db::pool",
                attempt = 1u64,
                error = &error as &dyn std::error::Error
            );
            tracing::warn!(target: "db::pool", "waiting for connection");
        };
        tokio::spawn(refresh.in_current_scope()).await.unwrap();
        monotelemetry::event!("ingest.finished", outcome = "ok", rows = 1_000u64);
    }
    .in_scope(incoming)
    .await;

    let mut events = memory.take();
    tokio::task::spawn_blocking(move || {
        let _guard = Context::enter_telemetry_suppressed_scope();
        provider.shutdown().unwrap();
    })
    .await
    .unwrap();
    stop.send(()).unwrap();
    let mut records = tokio::time::timeout(TIMEOUT, collector)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.take().is_empty());
    assert_eq!(records.len(), events.len());
    records.sort_by_key(|record| record.time_unix_nano);
    events.sort_by_key(|event| event.time);
    let mut saw_reqwest = false;
    for (event, record) in events.iter().zip(&records) {
        let component = event
            .source
            .get("component")
            .and_then(|v| v.as_str())
            .unwrap();
        saw_reqwest |= component.starts_with("reqwest::");
        assert_eq!(record.event_name, event.name);
        assert_eq!(i128::from(record.time_unix_nano), i128::from(event.time));
        let source = &record.attributes;
        assert!(source.iter().all(|a| a.key != "source.service"));
        if !record.severity_text.is_empty() {
            assert!(
                record.attributes.iter().all(|a| !matches!(
                    a.key.as_str(),
                    "body.message" | "body.level" | "body.error"
                ))
            );
        }
    }
    assert!(saw_reqwest);

    let (events, records): (Vec<_>, Vec<_>) = events
        .into_iter()
        .zip(records)
        .filter(|(event, _)| {
            matches!(
                event.source.get("component").and_then(|v| v.as_str()),
                Some(module_path!() | "db::pool")
            )
        })
        .unzip();
    let expected = [
        ("ingest.started", ""),
        ("log", "INFO"),
        ("retry", "WARN"),
        ("log", "WARN"),
        ("span", ""),
        ("ingest.finished", ""),
    ];
    assert_eq!(records.len(), expected.len());
    assert_eq!(events.len(), expected.len());
    assert!(events[0].body.is_empty());
    assert_eq!(events[1].body.get("level").unwrap(), "info");
    assert_eq!(events[2].body.get("level").unwrap(), "warn");
    assert_eq!(events[3].body.get("level").unwrap(), "warn");
    assert!(events[5].body.get("level").is_none());
    assert_eq!(events[1].body.get("rows").unwrap(), 1_000);
    assert_eq!(events[4].body.get("attributes").unwrap()["pool"], "ingest");
    assert_eq!(events[2].body.get("error").unwrap(), "offline");
    assert_eq!(
        attribute(&records[2].attributes, "exception.message"),
        &Value::StringValue("offline".into())
    );
    assert!(records[2].attributes.iter().all(|a| a.key != "error.type"));
    assert_eq!(events[4].body.get("span_name").unwrap(), "refresh");
    assert_eq!(events[4].context.get("trace_id"), None);
    assert!(events[4].body.get("duration_s").unwrap().as_f64().unwrap() >= 0.0);
    assert_eq!(
        attribute(&records[1].attributes, "body.rows"),
        &Value::IntValue(1_000)
    );
    for record in &records[2..4] {
        assert!(record.attributes.iter().all(|a| a.key != "body.pool"));
    }
    let Value::KvlistValue(attributes) = attribute(&records[4].attributes, "body.attributes")
    else {
        panic!("expected span attributes");
    };
    assert_eq!(
        attribute(&attributes.values, "pool"),
        &Value::StringValue("ingest".into())
    );
    assert_eq!(
        attribute(&records[2].attributes, "body.attempt"),
        &Value::IntValue(1)
    );
    for (i, (name, severity)) in expected.into_iter().enumerate() {
        let record = &records[i];
        assert!(
            record
                .attributes
                .iter()
                .all(|attr| attr.key != "event.name")
        );
        let component = if matches!(name, "log" | "retry") {
            "db::pool"
        } else {
            module_path!()
        };
        assert_eq!(events[i].source.get("component").unwrap(), component);
        let line = events[i]
            .source
            .get("code_location")
            .and_then(|v| v.as_str())
            .unwrap()
            .strip_prefix(concat!(file!(), ":"))
            .unwrap()
            .parse::<i64>()
            .unwrap();
        assert_eq!(
            attribute(&record.attributes, "code.file.path"),
            &Value::StringValue(file!().into())
        );
        assert_eq!(
            attribute(&record.attributes, "code.line.number"),
            &Value::IntValue(line)
        );
        assert_eq!(record.severity_text, severity);
        if name == "span" {
            assert!(
                record
                    .attributes
                    .iter()
                    .all(|a| a.key != "context.trace_id")
            );
        } else {
            assert_eq!(
                attribute(&record.attributes, "context.trace_id"),
                &Value::StringValue(parent[3..35].into())
            );
            assert_eq!(events[i].context.get("trace_id"), Some(&parent[3..35]));
        }
        assert!(record.trace_id.is_empty());
        assert!(record.span_id.is_empty());
        assert_eq!(events[i].name, name);
        assert_eq!(events[i].source.get("service").unwrap(), "ingest");
        println!("{record:?}");
    }
}
