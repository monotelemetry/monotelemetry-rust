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

use std::cell::Cell;
use std::io::Read as _;
use std::time::Duration;

use flate2::read::GzDecoder;
use monotelemetry::Emitter;
use monotelemetry::InScope;
use monotelemetry::MemorySink;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry_otel::OtelSink;
use monotelemetry_otel::opentelemetry::Context;
use monotelemetry_otel::opentelemetry::ContextGuard;
use monotelemetry_otel::opentelemetry::InstrumentationScope;
use monotelemetry_otel::opentelemetry_sdk::logs::SdkLoggerProvider;
use monotelemetry_w3c::Propagator;
use opentelemetry_http::Bytes;
use opentelemetry_http::HttpClient;
use opentelemetry_http::HttpError;
use opentelemetry_http::Request;
use opentelemetry_http::Response;
use opentelemetry_otlp::Compression;
use opentelemetry_otlp::LogExporter;
use opentelemetry_otlp::WithExportConfig as _;
use opentelemetry_otlp::WithHttpConfig as _;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use prost::Message;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::io::BufReader;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::runtime::Builder;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

const TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug)]
struct OnRuntime {
    client: reqwest::Client,
    handle: Handle,
}

#[async_trait::async_trait]
impl HttpClient for OnRuntime {
    async fn send_bytes(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
        let client = self.client.clone();
        self.handle
            .spawn(async move { client.send_bytes(request).await })
            .await?
    }
}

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

fn group<'a>(record: &'a LogRecord, key: &str) -> &'a [KeyValue] {
    let Value::KvlistValue(fields) = attribute(&record.attributes, key) else {
        panic!("missing group {key}")
    };
    &fields.values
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
            if record.severity_text.is_empty() {
                assert_eq!(scope, "monotelemetry");
            } else {
                assert!(!scope.is_empty());
                assert!(group(record, "source").iter().all(|a| a.key != "component"));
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

fn main() {
    thread_local! {
        static SUPPRESSION: Cell<Option<ContextGuard>> = const { Cell::new(None) };
    }

    let export = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .on_thread_start(|| SUPPRESSION.set(Some(Context::enter_telemetry_suppressed_scope())))
        .on_thread_stop(|| drop(SUPPRESSION.take()))
        .build()
        .unwrap();
    let http = {
        let _entered = export.enter();
        OnRuntime {
            client: http_client(),
            handle: export.handle().clone(),
        }
    };
    let app = Builder::new_current_thread().enable_all().build().unwrap();
    app.block_on(run(http));
}

async fn run(http: OnRuntime) {
    monotelemetry_log::Translator::new().install().unwrap();
    monotelemetry_tracing::Translator::new().install().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, mut stopped) = oneshot::channel();
    let collector = http.handle.spawn(async move {
        let mut records = Vec::new();
        loop {
            tokio::select! {
                connection = listener.accept() => receive(connection.unwrap().0, &mut records).await,
                _ = &mut stopped => return records,
            }
        }
    });
    let exporter = LogExporter::builder()
        .with_http()
        .with_http_client(http)
        .with_endpoint(format!("http://{addr}/v1/logs"))
        .with_compression(Compression::Gzip)
        .with_timeout(TIMEOUT)
        .build()
        .unwrap();
    let emitter = Emitter::builder()
        .source("component", module_path!())
        .source("service", "ingest");
    let resource = monotelemetry_otel::resource(emitter.source_fields());
    let provider = SdkLoggerProvider::builder()
        .with_resource(resource.clone())
        .with_batch_exporter(exporter)
        .build();
    let scope = InstrumentationScope::builder("monotelemetry").build();
    let memory = MemorySink::new();
    emitter
        .sink(OtelSink::new(scope, provider.clone()).with_resource(resource))
        .sink(
            memory
                .clone()
                .filter(|_| !Context::is_current_telemetry_suppressed()),
        )
        .build()
        .install()
        .unwrap();

    http_client()
        .get(format!("http://{addr}/health"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let request = Scope::current();
    let incoming = Propagator::default().with_trace_context().extract(
        request.context(),
        [],
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    );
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
                cause = &error as &dyn std::error::Error
            );
            tracing::warn!(target: "db::pool", "waiting for connection");
        };
        tokio::spawn(refresh.in_scope()).await.unwrap();
        monotelemetry::event!("ingest.finished", outcome = "ok", rows = 1_000u64);
    }
    .with_scope(request.with_context(incoming))
    .await;

    let mut events = memory.take();
    tokio::task::spawn_blocking(move || {
        let _guard = Context::enter_telemetry_suppressed_scope();
        provider.force_flush().unwrap();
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
        assert_eq!(
            i128::from(record.time_unix_nano),
            event.time.as_nanosecond()
        );
        let source = group(record, "source");
        assert!(source.iter().all(|a| a.key != "service"));
        if record.severity_text.is_empty() {
            assert_eq!(
                attribute(source, "component"),
                &Value::StringValue(component.into())
            );
        } else {
            assert!(
                group(record, "body")
                    .iter()
                    .all(|a| !matches!(a.key.as_str(), "message" | "level" | "cause"))
            );
        }
    }
    assert!(saw_reqwest);

    records.retain(|record| group(record, "context").iter().any(|a| a.key == "trace_id"));
    events.retain(|event| event.context.get("trace_id").is_some());
    let expected = [
        ("ingest.started", ""),
        ("log", "INFO"),
        ("span.started", ""),
        ("retry", "WARN"),
        ("log", "WARN"),
        ("span.ended", ""),
        ("ingest.finished", ""),
    ];
    assert_eq!(records.len(), expected.len());
    assert_eq!(events.len(), expected.len());
    assert!(events[0].body.is_empty());
    assert_eq!(events[1].body["level"], "info");
    assert_eq!(events[3].body["level"], "warn");
    assert_eq!(events[4].body["level"], "warn");
    assert!(events[6].body.get("level").is_none());
    assert_eq!(events[1].body["rows"], 1_000);
    assert_eq!(events[3].body["pool"], "ingest");
    assert_eq!(events[3].body["cause"], "offline");
    assert_eq!(
        attribute(&records[3].attributes, "exception.message"),
        &Value::StringValue("offline".into())
    );
    assert!(records[3].attributes.iter().all(|a| a.key != "error.type"));
    assert_eq!(events[2].body["span_name"], "refresh");
    assert_eq!(events[2].context, events[3].context);
    assert_eq!(events[2].context, events[5].context);
    assert_eq!(
        attribute(group(&records[1], "body"), "rows"),
        &Value::IntValue(1_000)
    );
    assert_eq!(
        attribute(group(&records[3], "body"), "pool"),
        &Value::StringValue("ingest".into())
    );
    assert_eq!(
        attribute(group(&records[3], "body"), "attempt"),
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
        assert_eq!(events[i].source["component"], component);
        let line = events[i]
            .source
            .get("location")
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
        assert_eq!(
            attribute(group(record, "context"), "trace_id"),
            &Value::StringValue("4bf92f3577b34da6a3ce929d0e0e4736".into())
        );
        assert!(record.trace_id.is_empty());
        assert_eq!(
            events[i].context.get("trace_id"),
            events[0].context.get("trace_id")
        );
        assert!(record.span_id.is_empty());
        assert_eq!(events[i].name, name);
        assert_eq!(events[i].source["service"], "ingest");
        println!("{record:?}");
    }
}
