use std::io::Read as _;
use std::time::Duration;

use daymark::Context;
use daymark::Emitter;
use daymark::MemorySink;
use daymark_otel::OtelSink;
use daymark_otel::opentelemetry::InstrumentationScope;
use daymark_otel::opentelemetry_sdk::logs::SdkLoggerProvider;
use daymark_w3c::Propagator;
use flate2::read::GzDecoder;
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

fn attribute<'a>(attributes: &'a [KeyValue], key: &str) -> &'a Value {
    attributes
        .iter()
        .find(|attr| attr.key == key)
        .and_then(|attr| attr.value.as_ref()?.value.as_ref())
        .unwrap_or_else(|| panic!("missing attribute {key}"))
}

async fn collect(listener: TcpListener) -> Vec<LogRecord> {
    let (stream, _) = listener.accept().await.unwrap();
    let mut io = BufReader::new(stream);
    let mut line = String::new();
    io.read_line(&mut line).await.unwrap();
    assert!(line.starts_with("POST /v1/logs "));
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
    let mut compressed = vec![0; size.unwrap()];
    io.read_exact(&mut compressed).await.unwrap();
    let mut raw = Vec::new();
    GzDecoder::new(&compressed[..])
        .read_to_end(&mut raw)
        .unwrap();
    let mut request = ExportLogsServiceRequest::decode(raw.as_slice()).unwrap();
    io.get_mut().write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
    let group = &mut request.resource_logs[0];
    let resource = group.resource.as_ref().unwrap();
    assert_eq!(
        attribute(&resource.attributes, "service.name"),
        &Value::StringValue("ingest".into())
    );
    let logs = &mut group.scope_logs[0];
    assert_eq!(logs.scope.as_ref().unwrap().name, "daymark");
    std::mem::take(&mut logs.log_records)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    daymark_log::Translator::new()
        .filter(|target, level| target == "db::pool" && level == log::Level::Info)
        .install()
        .unwrap();
    daymark_tracing::Translator::new()
        .filter(|target, level| target == "db::pool" && level == tracing::Level::WARN)
        .with_span_fields()
        .install()
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let collector = tokio::spawn(collect(listener));
    let exporter = LogExporter::builder()
        .with_http()
        .with_endpoint(format!("http://{addr}/v1/logs"))
        .with_compression(Compression::Gzip)
        .with_timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let emitter = Emitter::builder().resource("service", "ingest");
    let provider = SdkLoggerProvider::builder()
        .with_resource(daymark_otel::resource(emitter.resources()))
        .with_batch_exporter(exporter)
        .build();
    let scope = InstrumentationScope::builder("daymark").build();
    let memory = MemorySink::new();
    emitter
        .sink(OtelSink::new(scope, provider.clone()))
        .sink(memory.clone())
        .build()
        .install()
        .unwrap();
    let request = Propagator::default().with_trace_context().extract(
        &Context::current(),
        [],
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    );
    request
        .bind(async {
            daymark::event!("ingest.started", level = "info");
            log::info!(target: "db::pool", rows = 1_000u64; "read batch");
            tokio::spawn(Context::current().bind(async {
                let _span = tracing::info_span!("refresh", pool = "ingest").entered();
                tracing::warn!(name: "retry", target: "db::pool", attempt = 1u64);
            }))
            .await
            .unwrap();
            daymark::event!("ingest.finished", outcome = "ok", rows = 1_000u64);
        })
        .await;
    tokio::task::spawn_blocking(move || provider.shutdown())
        .await
        .unwrap()
        .unwrap();
    let records = tokio::time::timeout(Duration::from_secs(3), collector)
        .await
        .unwrap()
        .unwrap();
    let events = memory.take();
    let expected = [
        ("ingest.started", "INFO"),
        ("db.pool", "INFO"),
        ("db.pool.retry", "WARN"),
        ("ingest.finished", ""),
    ];
    assert_eq!(records.len(), expected.len());
    assert_eq!(events.len(), expected.len());
    assert_eq!(events[0].body["level"], "info");
    assert_eq!(events[1].body["level"], "info");
    assert_eq!(events[2].body["level"], "warn");
    assert!(events[3].body.get("level").is_none());
    assert_eq!(events[1].body["rows"], 1_000);
    assert_eq!(events[2].body["pool"], "ingest");
    assert_eq!(
        attribute(&records[1].attributes, "rows"),
        &Value::IntValue(1_000)
    );
    assert_eq!(
        attribute(&records[2].attributes, "pool"),
        &Value::StringValue("ingest".into())
    );
    assert_eq!(
        attribute(&records[2].attributes, "attempt"),
        &Value::IntValue(1)
    );
    assert_eq!(records[0].trace_id.len(), 16);
    for (i, (name, severity)) in expected.into_iter().enumerate() {
        let record = &records[i];
        if name.starts_with("db.") {
            assert!(record.event_name.is_empty());
            assert_eq!(
                attribute(&record.attributes, "event.name"),
                &Value::StringValue(name.into())
            );
        } else {
            assert_eq!(record.event_name, name);
        }
        assert_eq!(record.severity_text, severity);
        assert_eq!(record.trace_id, records[0].trace_id);
        assert_eq!(events[i].context, events[0].context);
        assert!(record.span_id.iter().all(|byte| *byte == 0));
        assert_eq!(events[i].name, name);
        assert_eq!(events[i].resource.get("service"), Some("ingest"));
        println!("{record:?}");
    }
}
