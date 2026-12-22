use std::hint::black_box;
use std::io::BufRead as _;
use std::io::BufReader;
use std::io::Read as _;
use std::io::Write as _;
use std::net::TcpListener;
use std::time::Instant;

use daymark::Emitter;
use daymark_otel::Compression;
use daymark_otel::OtlpSink;
use daymark_otel::OtlpSinkConfig;
use tokio::runtime::Runtime;

const RECORDS: usize = 32_768;

fn collect(listener: TcpListener) {
    let (socket, _) = listener.accept().unwrap();
    let mut input = BufReader::new(socket);
    let mut line = String::new();
    let mut payload = Vec::new();
    loop {
        let mut len = None;
        loop {
            line.clear();
            if input.read_line(&mut line).unwrap() == 0 {
                return;
            }
            if line == "\r\n" {
                break;
            }
            if let Some((key, value)) = line.split_once(':')
                && key.eq_ignore_ascii_case("content-length")
            {
                len = Some(value.trim().parse::<usize>().unwrap());
            }
        }
        payload.resize(len.unwrap(), 0);
        input.read_exact(&mut payload).unwrap();
        input.get_mut().write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\n\r\n",
        ).unwrap();
    }
}

fn bench(rt: &Runtime, sink: &OtlpSink, name: &str, emit: impl Fn(usize)) {
    let mut enqueue = [0.0; 7];
    let mut total = [0.0; 7];
    for round in 0..=total.len() {
        let before = sink.stats().delivered;
        let start = Instant::now();
        for i in 0..RECORDS {
            emit(black_box(i));
        }
        let queued = start.elapsed();
        assert_eq!(sink.stats().queued_events, RECORDS);
        assert!(rt.block_on(sink.flush()));
        let flushed = start.elapsed();
        assert_eq!(sink.stats().dropped, 0);
        assert_eq!(sink.stats().delivered - before, RECORDS as u64);
        if round != 0 {
            enqueue[round - 1] = queued.as_nanos() as f64 / RECORDS as f64;
            total[round - 1] = flushed.as_nanos() as f64 / RECORDS as f64;
        }
    }
    enqueue.sort_by(f64::total_cmp);
    total.sort_by(f64::total_cmp);
    println!(
        "{name:20} enqueue={:7.2} ns/record   through_flush={:7.2} ns/record",
        enqueue[enqueue.len() / 2],
        total[total.len() / 2],
    );
}

fn main() {
    #[derive(serde::Serialize)]
    struct Detail {
        code: u64,
        route: &'static str,
        buckets: [u64; 4],
    }
    let detail = Detail {
        code: 200,
        route: "/orders/{id}",
        buckets: [4, 9, 7, 30],
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let collector = std::thread::spawn(move || collect(listener));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let sink = OtlpSink::spawn_on(
        rt.handle(),
        OtlpSinkConfig::new(format!("http://{addr}"))
            .compression(Compression::None)
            .max_queue_events(RECORDS)
            .max_queue_bytes(128 * 1024 * 1024)
            .max_batch_events(1024)
            .max_batch_bytes(4 * 1024 * 1024)
            .max_retries(0),
    )
    .unwrap();
    let emitter = Emitter::builder()
        .resource("service", "bench")
        .resource("instance_id", "bench-0")
        .sink(sink.clone())
        .build();
    let ctx = emitter
        .context()
        .with("tenant_id", "acme")
        .with("request_id", "req-bench-1")
        .with("trace_id", "4bf92f3577b34da6a3ce929d0e0e4736");
    ctx.run(|| {
        bench(&rt, &sink, "flat", |seq| {
            daymark::event!(
                "checkout.finished",
                level = "info",
                status = black_box(200u16),
                duration_s = black_box(0.018),
                seq
            );
        });
        bench(&rt, &sink, "nested_serde", |seq| {
            daymark::event!(
                "checkout.finished",
                level = "info",
                detail = black_box(&detail),
                duration_s = black_box(0.018),
                seq
            );
        });
        bench(&rt, &sink, "nested_native", |seq| {
            let detail = black_box(&detail);
            let [a, b, c, d] = detail.buckets;
            daymark::event!(
                "checkout.finished",
                level = "info",
                detail = { code: detail.code, route: detail.route, buckets: [a, b, c, d] },
                duration_s = black_box(0.018),
                seq,
            );
        });
    });
    rt.block_on(sink.shutdown());
    drop(rt);
    collector.join().unwrap();
}
