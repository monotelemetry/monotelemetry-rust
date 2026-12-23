use std::io::Read as _;
use std::time::Duration;

use flate2::read::GzDecoder;
use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::MemorySink;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry_otel::OtelSink;
use monotelemetry_otel::opentelemetry::InstrumentationScope;
use monotelemetry_otel::opentelemetry_sdk::logs::SdkLoggerProvider;
use monotelemetry_w3c::Propagator;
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
    assert_eq!(logs.scope.as_ref().unwrap().name, "monotelemetry");
    std::mem::take(&mut logs.log_records)
}

fn exportable(event: &Event<'_>) -> bool {
    let component = event
        .source
        .get("component")
        .and_then(|s| s.split("::").next());
    !matches!(
        component,
        Some("reqwest" | "hyper" | "hyper_util" | "tonic" | "h2" | "tower" | "rustls")
    )
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    monotelemetry_log::Translator::new().install().unwrap();
    monotelemetry_tracing::Translator::new().install().unwrap();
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
    let emitter = Emitter::builder()
        .source("component", module_path!())
        .source("service", "ingest");
    let provider = SdkLoggerProvider::builder()
        .with_resource(monotelemetry_otel::resource(emitter.source_fields()))
        .with_batch_exporter(exporter)
        .build();
    let scope = InstrumentationScope::builder("monotelemetry").build();
    let memory = MemorySink::new();
    emitter
        .sink(OtelSink::new(scope, provider.clone()).filter(exportable))
        .sink(
            memory
                .clone()
                .filter(|event| event.context.get("trace_id").is_some()),
        )
        .build()
        .install()
        .unwrap();
    let request = Scope::current();
    let incoming = Propagator::default().with_trace_context().extract(
        request.context(),
        [],
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    );
    request
        .with_context(incoming)
        .bind(async {
            log::debug!(target: "reqwest::connect", "connecting to upstream");
            monotelemetry::event!("ingest.started", level = "info");
            log::info!(target: "db::pool", rows = 1_000u64; "read batch");
            tokio::spawn(Scope::current().bind(async {
                let _span = tracing::info_span!("refresh", pool = "ingest").entered();
                tracing::warn!(name: "retry", target: "db::pool", attempt = 1u64);
                tracing::warn!(target: "db::pool", "waiting for connection");
            }))
            .await
            .unwrap();
            monotelemetry::event!("ingest.finished", outcome = "ok", rows = 1_000u64);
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
    let (connection, events) = events.split_first().unwrap();
    assert_eq!(connection.source.get("component"), Some("reqwest::connect"));
    assert_eq!(connection.body["level"], "debug");
    let expected = [
        ("ingest.started", "INFO"),
        ("log.record", "INFO"),
        ("retry", "WARN"),
        ("log.record", "WARN"),
        ("ingest.finished", ""),
    ];
    assert_eq!(records.len(), expected.len());
    assert_eq!(events.len(), expected.len());
    assert_eq!(events[0].body["level"], "info");
    assert_eq!(events[1].body["level"], "info");
    assert_eq!(events[2].body["level"], "warn");
    assert_eq!(events[3].body["level"], "warn");
    assert!(events[4].body.get("level").is_none());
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
        assert_eq!(record.event_name, name);
        assert_eq!(
            i128::from(record.time_unix_nano),
            events[i].time.as_nanosecond()
        );
        assert!(
            record
                .attributes
                .iter()
                .all(|attr| attr.key != "event.name")
        );
        let component = if matches!(name, "log.record" | "retry") {
            "db::pool"
        } else {
            module_path!()
        };
        assert_eq!(events[i].source.get("component"), Some(component));
        assert_eq!(
            attribute(&record.attributes, "component"),
            &Value::StringValue(component.into())
        );
        let line = events[i]
            .source
            .get("location")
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
        assert_eq!(record.trace_id, records[0].trace_id);
        assert_eq!(events[i].context, events[0].context);
        assert!(record.span_id.iter().all(|byte| *byte == 0));
        assert_eq!(events[i].name, name);
        assert_eq!(events[i].source.get("service"), Some("ingest"));
        println!("{record:?}");
    }
}
