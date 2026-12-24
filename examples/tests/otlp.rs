use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::routing::post;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry_otel::OtelSink;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use prost::Message;
use tokio::sync::oneshot;

#[test]
fn exporter_traffic_does_not_generate_more_events() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/logs", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let (events, observed) = mpsc::channel();
    let (stop, stopped) = oneshot::channel();
    let receiver = std::thread::spawn(move || {
        Scope::suppress(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let collector = Router::new().route(
                        "/v1/logs",
                        post(move |body: Bytes| {
                            let batch = ExportLogsServiceRequest::decode(body).unwrap();
                            for resource in batch.resource_logs {
                                for scope in resource.scope_logs {
                                    for record in scope.log_records {
                                        events.send(record.event_name).unwrap();
                                    }
                                }
                            }
                            async {}
                        }),
                    );
                    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                    axum::serve(listener, collector)
                        .with_graceful_shutdown(async { stopped.await.unwrap() })
                        .await
                        .unwrap();
                });
        });
    });
    let app = Emitter::builder().source("service", "comments");
    let sink = OtelSink::http(app.source_fields(), &endpoint).unwrap();
    app.sink(sink.clone()).build().install().unwrap();
    monotelemetry_tracing::Translator::new().install().unwrap();
    monotelemetry_log::Translator::new().install().unwrap();
    monotelemetry::event!("comment.posted");
    sink.flush().unwrap();
    assert_eq!(
        observed.recv_timeout(Duration::from_secs(3)).unwrap(),
        "comment.posted"
    );
    sink.flush().unwrap();
    sink.shutdown().unwrap();
    stop.send(()).unwrap();
    receiver.join().unwrap();
    assert_eq!(observed.into_iter().count(), 0);
}
