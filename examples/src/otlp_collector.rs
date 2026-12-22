use std::io::Read as _;
use std::time::Duration;

use daymark::Context;
use daymark::Emitter;
use daymark::MemorySink;
use daymark_log::LogBridge;
use daymark_otel::Compression;
use daymark_otel::OtlpSink;
use daymark_otel::OtlpSinkConfig;
use daymark_tracing::TracingBridge;
use daymark_w3c::Propagator;
use flate2::read::GzDecoder;
use prost::Message;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::io::BufReader;
use tokio::net::TcpListener;

#[derive(Message)]
struct Request {
    #[prost(message, repeated, tag = "1")]
    resources: Vec<ResourceLogs>,
}

#[derive(Message)]
struct ResourceLogs {
    #[prost(message, repeated, tag = "2")]
    scopes: Vec<ScopeLogs>,
}

#[derive(Message)]
struct ScopeLogs {
    #[prost(message, repeated, tag = "2")]
    records: Vec<Record>,
}

#[derive(Message)]
struct Record {
    #[prost(string, tag = "3")]
    severity: String,
    #[prost(bytes = "vec", tag = "9")]
    trace_id: Vec<u8>,
    #[prost(string, tag = "12")]
    name: String,
}

async fn collect(listener: TcpListener) -> Vec<Record> {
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
    let mut request = Request::decode(raw.as_slice()).unwrap();
    io.get_mut().write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nTransfer-Encoding: chunked\r\n\r\n").await.unwrap();
    tokio::time::sleep(Duration::from_millis(6)).await;
    io.get_mut().write_all(b"0\r\n\r\n").await.unwrap();
    let records = std::mem::take(&mut request.resources[0].scopes[0].records);
    tokio::time::sleep(Duration::from_millis(20)).await;
    records
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    LogBridge::new().install().unwrap();
    TracingBridge::new().install().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let collector = tokio::spawn(collect(listener));
    let config = OtlpSinkConfig::new(format!("http://{addr}"))
        .compression(Compression::Gzip)
        .push_interval(Duration::from_secs(60))
        .max_retries(0)
        .request_timeout(Duration::from_secs(3));
    let sink = OtlpSink::spawn(config).unwrap();
    let memory = MemorySink::new();
    Emitter::builder()
        .resource("service", "ingest")
        .sink(sink.clone())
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
            tokio::spawn(async {
                let _span = tracing::info_span!("refresh", pool = "ingest").entered();
                tracing::warn!(name: "pool.retry", attempt = 1u64);
            })
            .await
            .unwrap();
            daymark::event!("ingest.finished", outcome = "ok", rows = 1_000u64);
        })
        .await;
    assert!(sink.flush().await);
    let records = tokio::time::timeout(Duration::from_secs(3), collector)
        .await
        .unwrap()
        .unwrap();
    sink.shutdown().await;
    let events = memory.take();
    let expected = [
        ("ingest.started", "INFO", 16),
        ("db.pool", "INFO", 16),
        ("pool.retry", "WARN", 0),
        ("ingest.finished", "", 16),
    ];
    assert_eq!(records.len(), expected.len());
    assert_eq!(events.len(), expected.len());
    assert_eq!(events[0].body["level"], "info");
    assert_eq!(events[1].body["level"], "info");
    assert_eq!(events[2].body["level"], "warn");
    assert!(events[3].body.get("level").is_none());
    assert_eq!(events[1].body["rows"], 1_000);
    assert_eq!(events[2].body["pool"], "ingest");
    assert!(events[2].context.is_empty());
    assert_eq!((sink.stats().delivered, sink.stats().dropped), (4, 0));
    for (i, (name, severity, trace_len)) in expected.into_iter().enumerate() {
        let record = &records[i];
        assert_eq!(record.name, name);
        assert_eq!(record.severity, severity);
        assert_eq!(record.trace_id.len(), trace_len);
        assert_eq!(events[i].name, name);
        assert_eq!(events[i].resource.get("service"), Some("ingest"));
        println!("{record:?}");
    }
}
