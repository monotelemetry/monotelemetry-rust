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

use std::future::poll_fn;
use std::time::Duration;

use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry_scopedb::ScopeDBSink;
use monotelemetry_scopedb::scopedb_client::Client;
use tokio::net::TcpListener;

#[tokio::test]
async fn global_translators_do_not_recapture_the_transport() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::builder(format!("http://{}", listener.local_addr().unwrap()))
        .build()
        .unwrap();
    let sink = ScopeDBSink::new(client.table("events")).unwrap();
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
    report.unwrap_err();
    assert_eq!(sink.stats().ambiguous_rows, 3);
    assert_eq!(sink.stats().accepted_rows, 3);
    sink.shutdown().await.unwrap();
    assert_eq!(sink.stats().last_report.unwrap().accepted_rows, 0);
}
