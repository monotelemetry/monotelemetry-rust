use std::future::poll_fn;
use std::time::Duration;

use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry_scopedb::ScopeDbSink;
use monotelemetry_scopedb::scopedb_client::Client;
use tokio::net::TcpListener;

#[tokio::test]
async fn global_translators_do_not_recapture_the_transport() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::builder(format!("http://{}", listener.local_addr().unwrap()))
        .build()
        .unwrap();
    let sink = ScopeDbSink::new(client.table("events")).unwrap();
    monotelemetry_log::Translator::new().install().unwrap();
    monotelemetry_tracing::Translator::new().install().unwrap();
    Emitter::builder()
        .sink(sink.clone())
        .build()
        .install()
        .unwrap();
    monotelemetry::event!("comment.posted");
    log::warn!("moderation pending");
    tracing::info!("indexing");
    let reset = poll_fn(|cx| {
        Scope::suppress(|| listener.poll_accept(cx).map(|result| drop(result.unwrap())))
    });
    let (report, _) = tokio::time::timeout(Duration::from_secs(6), async {
        tokio::join!(sink.flush(), reset)
    })
    .await
    .unwrap();
    assert_eq!(report.unwrap().ambiguous_rows, 3);
    assert_eq!(sink.stats().accepted_rows, 3);
    assert_eq!(sink.shutdown().await.unwrap().accepted_rows, 0);
}
